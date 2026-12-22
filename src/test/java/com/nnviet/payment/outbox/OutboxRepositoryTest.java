package com.nnviet.payment.outbox;

import com.nnviet.payment.testsupport.TestDb;
import io.vertx.core.json.JsonObject;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class OutboxRepositoryTest {

    private static final long LEASE_MS = 30_000;
    private static final int MAX_ATTEMPTS = 3;

    private final OutboxRepository outbox = new OutboxRepository();
    private final OutboxWriter writer = new OutboxWriter();

    @BeforeAll
    static void requireDb() throws Exception {
        Assumptions.assumeTrue(TestDb.available(), TestDb.SKIP_MESSAGE);
        TestDb.ensureSchema();
    }

    @BeforeEach
    void clean() throws Exception {
        TestDb.truncateAll();
    }

    @Test
    void claimSkipsALiveLeaseAndTakesAnExpiredOne() throws Exception {
        try (Connection conn = TestDb.open()) {
            long live = insertEvent(conn);
            long expired = insertEvent(conn);
            long free = insertEvent(conn);
            setLease(conn, live, "now() + interval '1 minute'");
            setLease(conn, expired, "now() - interval '1 second'");

            List<OutboxRepository.PendingEvent> claimed =
                    outbox.claim(conn, 10, UUID.randomUUID(), LEASE_MS);

            assertEquals(List.of(expired, free),
                    claimed.stream().map(OutboxRepository.PendingEvent::id).toList());
        }
    }

    @Test
    void onlyTheTriedEventIsCountedWhenTheBatchStops() throws Exception {
        try (Connection conn = TestDb.open()) {
            long first = insertEvent(conn);
            long second = insertEvent(conn);
            long third = insertEvent(conn);
            UUID token = UUID.randomUUID();
            outbox.claim(conn, 10, token, LEASE_MS);

            // the first publish fails: the relay stops and releases the batch
            assertTrue(outbox.startAttempt(conn, first, token, LEASE_MS));
            outbox.release(conn, List.of(first, second, third), token);

            assertEquals(1, attempts(conn, first));
            assertEquals(0, attempts(conn, second));
            assertEquals(0, attempts(conn, third));
            for (long id : List.of(first, second, third)) {
                assertNull(leaseToken(conn, id), "row " + id + " must be free to claim again");
            }
        }
    }

    @Test
    void aStaleClaimCannotTryOrReleaseARowTakenOver() throws Exception {
        try (Connection conn = TestDb.open()) {
            long id = insertEvent(conn);
            UUID stale = UUID.randomUUID();
            outbox.claim(conn, 10, stale, LEASE_MS);
            setLease(conn, id, "now() - interval '1 second'");
            UUID current = UUID.randomUUID();
            assertEquals(1, outbox.claim(conn, 10, current, LEASE_MS).size());

            assertFalse(outbox.startAttempt(conn, id, stale, LEASE_MS));
            outbox.release(conn, List.of(id), stale);

            assertEquals(0, attempts(conn, id));
            assertEquals(current, leaseToken(conn, id));
        }
    }

    @Test
    void markIgnoresTheLeaseAndIsNotClaimedAgain() throws Exception {
        try (Connection conn = TestDb.open()) {
            long id = insertEvent(conn);
            outbox.claim(conn, 10, UUID.randomUUID(), LEASE_MS);
            // the lease moved to another claim while the publish was succeeding
            setLease(conn, id, "now() + interval '1 minute'");

            outbox.markPublished(conn, id);

            assertNotNull(publishedAt(conn, id));
            assertNull(leaseToken(conn, id));
            setLease(conn, id, "now() - interval '1 second'");
            assertTrue(outbox.claim(conn, 10, UUID.randomUUID(), LEASE_MS).isEmpty());
        }
    }

    @Test
    void aFailedTryWaitsBeforeItCanBeClaimedAgain() throws Exception {
        try (Connection conn = TestDb.open()) {
            long id = insertEvent(conn);
            UUID token = UUID.randomUUID();
            outbox.claim(conn, 10, token, LEASE_MS);
            outbox.startAttempt(conn, id, token, LEASE_MS);

            assertFalse(outbox.recordFailure(
                    conn, id, token, true, MAX_ATTEMPTS, 60_000, 120_000));

            assertNull(leaseToken(conn, id));
            assertNull(column(conn, id, "dead_at", OffsetDateTime.class));
            assertTrue(waitMs(conn, id) > 55_000, "first wait is the base, 60 s");
            assertTrue(outbox.claim(conn, 10, UUID.randomUUID(), LEASE_MS).isEmpty());
        }
    }

    @Test
    void theLastCountedFailureSetsTheEventAside() throws Exception {
        try (Connection conn = TestDb.open()) {
            long id = insertEvent(conn);
            setFailures(conn, id, MAX_ATTEMPTS - 1);
            UUID token = UUID.randomUUID();
            outbox.claim(conn, 10, token, LEASE_MS);
            outbox.startAttempt(conn, id, token, LEASE_MS);

            assertTrue(outbox.recordFailure(conn, id, token, true, MAX_ATTEMPTS, 1, 1));

            assertNotNull(column(conn, id, "dead_at", OffsetDateTime.class));
            assertEquals(MAX_ATTEMPTS, failures(conn, id));
            assertNull(leaseToken(conn, id));
            assertNull(column(conn, id, "lease_until", OffsetDateTime.class));
            assertTrue(outbox.claim(conn, 10, UUID.randomUUID(), LEASE_MS).isEmpty());
        }
    }

    @Test
    void aStaleClaimCannotRecordAFailure() throws Exception {
        try (Connection conn = TestDb.open()) {
            long id = insertEvent(conn);
            // one counted failure away from set-aside, so a wrongly applied update would show
            setFailures(conn, id, MAX_ATTEMPTS - 1);
            outbox.claim(conn, 10, UUID.randomUUID(), LEASE_MS);

            assertFalse(outbox.recordFailure(
                    conn, id, UUID.randomUUID(), true, MAX_ATTEMPTS, 1, 1));

            assertNull(column(conn, id, "dead_at", OffsetDateTime.class));
            assertEquals(MAX_ATTEMPTS - 1, failures(conn, id));
            assertNotNull(leaseToken(conn, id));
        }
    }

    @Test
    void anUncountedFailureNeverSetsTheEventAside() throws Exception {
        try (Connection conn = TestDb.open()) {
            long id = insertEvent(conn);
            setAttempts(conn, id, MAX_ATTEMPTS * 10);
            setFailures(conn, id, MAX_ATTEMPTS - 1);
            UUID token = UUID.randomUUID();
            outbox.claim(conn, 10, token, LEASE_MS);
            outbox.startAttempt(conn, id, token, LEASE_MS);

            assertFalse(outbox.recordFailure(
                    conn, id, token, false, MAX_ATTEMPTS, 60_000, 120_000));

            assertNull(column(conn, id, "dead_at", OffsetDateTime.class));
            assertEquals(MAX_ATTEMPTS - 1, failures(conn, id));
            assertTrue(waitMs(conn, id) > 115_000, "still waits, at the cap of 120 s");
        }
    }

    @Test
    void theWaitStaysAtTheCapForAHugeAttemptCount() throws Exception {
        try (Connection conn = TestDb.open()) {
            long id = insertEvent(conn);
            setAttempts(conn, id, 1_000_000);
            UUID token = UUID.randomUUID();
            outbox.claim(conn, 10, token, LEASE_MS);

            assertFalse(outbox.recordFailure(
                    conn, id, token, true, Integer.MAX_VALUE, 1_000, 300_000));

            long waitMs = waitMs(conn, id);
            assertTrue(waitMs > 295_000 && waitMs <= 300_000, "wait capped at 300 s, got " + waitMs);
        }
    }

    @Test
    void markClearsASetAsideFlag() throws Exception {
        try (Connection conn = TestDb.open()) {
            long id = insertEvent(conn);
            try (PreparedStatement ps = conn.prepareStatement(
                    "UPDATE outbox SET dead_at = now() WHERE id = ?")) {
                ps.setLong(1, id);
                ps.executeUpdate();
            }

            outbox.markPublished(conn, id);

            assertNotNull(publishedAt(conn, id));
            assertNull(column(conn, id, "dead_at", OffsetDateTime.class));
        }
    }

    private void setFailures(Connection conn, long id, int failures) throws Exception {
        try (PreparedStatement ps = conn.prepareStatement(
                "UPDATE outbox SET failures = ? WHERE id = ?")) {
            ps.setInt(1, failures);
            ps.setLong(2, id);
            ps.executeUpdate();
        }
    }

    private int failures(Connection conn, long id) throws Exception {
        return (Integer) column(conn, id, "failures", Integer.class);
    }

    private void setAttempts(Connection conn, long id, int attempts) throws Exception {
        try (PreparedStatement ps = conn.prepareStatement(
                "UPDATE outbox SET attempts = ? WHERE id = ?")) {
            ps.setInt(1, attempts);
            ps.setLong(2, id);
            ps.executeUpdate();
        }
    }

    /** How far in the future the row's lease ends, in ms. */
    private long waitMs(Connection conn, long id) throws Exception {
        try (PreparedStatement ps = conn.prepareStatement(
                "SELECT (extract(epoch FROM lease_until - now()) * 1000)::bigint "
                        + "FROM outbox WHERE id = ?")) {
            ps.setLong(1, id);
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                return rs.getLong(1);
            }
        }
    }

    private long insertEvent(Connection conn) throws Exception {
        UUID eventId = writer.write(conn, "test.event", new JsonObject().put("n", 1));
        try (PreparedStatement ps = conn.prepareStatement(
                "SELECT id FROM outbox WHERE event_id = ?")) {
            ps.setObject(1, eventId);
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                return rs.getLong(1);
            }
        }
    }

    /** Gives the row a lease held by some other claim, ending at the given SQL time. */
    private void setLease(Connection conn, long id, String until) throws Exception {
        try (PreparedStatement ps = conn.prepareStatement(
                "UPDATE outbox SET lease_token = ?, lease_until = " + until + " WHERE id = ?")) {
            ps.setObject(1, UUID.randomUUID());
            ps.setLong(2, id);
            ps.executeUpdate();
        }
    }

    private int attempts(Connection conn, long id) throws Exception {
        return (int) column(conn, id, "attempts", Integer.class);
    }

    private UUID leaseToken(Connection conn, long id) throws Exception {
        return (UUID) column(conn, id, "lease_token", UUID.class);
    }

    private Object publishedAt(Connection conn, long id) throws Exception {
        return column(conn, id, "published_at", OffsetDateTime.class);
    }

    private Object column(Connection conn, long id, String name, Class<?> type) throws Exception {
        try (PreparedStatement ps = conn.prepareStatement(
                "SELECT " + name + " FROM outbox WHERE id = ?")) {
            ps.setLong(1, id);
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                return rs.getObject(1, type);
            }
        }
    }
}
