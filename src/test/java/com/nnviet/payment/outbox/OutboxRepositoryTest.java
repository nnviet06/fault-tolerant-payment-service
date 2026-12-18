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
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class OutboxRepositoryTest {

    private static final long LEASE_MS = 30_000;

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
        return column(conn, id, "published_at", java.time.OffsetDateTime.class);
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
