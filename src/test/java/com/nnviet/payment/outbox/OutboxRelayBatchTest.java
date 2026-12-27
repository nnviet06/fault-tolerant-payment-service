package com.nnviet.payment.outbox;

import com.nnviet.payment.common.db.Tx;
import com.nnviet.payment.testsupport.TestDb;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import io.vertx.core.json.JsonObject;
import org.apache.kafka.common.errors.RecordTooLargeException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** One relay batch against the real outbox table: what each kind of failure leaves behind. */
class OutboxRelayBatchTest {

    private static final int CONNECTION_TIMEOUT_MS = 250; // the shortest Hikari allows
    private static final int PUBLISH_THREADS = 2;
    private static final long PUBLISH_TIMEOUT_MS = 5_000;
    private static final long SHORT_PUBLISH_TIMEOUT_MS = 200;

    private final OutboxRepository repository = new OutboxRepository();
    private final CountDownLatch hung = new CountDownLatch(1);
    private HikariDataSource dataSource;

    @BeforeEach
    void setUp() throws Exception {
        Assumptions.assumeTrue(TestDb.available(), TestDb.SKIP_MESSAGE);
        TestDb.ensureSchema();
        TestDb.truncateAll();
        HikariConfig config = new HikariConfig();
        config.setJdbcUrl(TestDb.URL);
        config.setUsername(TestDb.USER);
        config.setPassword(TestDb.PASSWORD);
        config.setMaximumPoolSize(1);
        config.setConnectionTimeout(CONNECTION_TIMEOUT_MS);
        dataSource = new HikariDataSource(config);
    }

    @AfterEach
    void tearDown() {
        hung.countDown();
        if (dataSource != null) {
            dataSource.close();
        }
    }

    @Test
    void publishesTheBatchInOrderAndMarksIt() throws Exception {
        List<UUID> written = insertEvents(3);
        List<UUID> published = new ArrayList<>();

        assertEquals(3, relay(event -> {
            assertEquals(0, dataSource.getHikariPoolMXBean().getActiveConnections(),
                    "no connection may be held during a publish");
            assertEquals(1, count("attempts = 1 AND event_id = '" + event.eventId() + "'"),
                    "the try must be committed before the publish");
            published.add(event.eventId());
        }).relayOnce());

        assertEquals(written, published);
        assertEquals(3, count("published_at IS NOT NULL AND attempts = 1 AND lease_token IS NULL"));
    }

    @Test
    void aFailureTheEventCausedIsCounted() throws Exception {
        insertEvents(1);
        PermanentPublishException rejected = new PermanentPublishException(
                "rejected", new RecordTooLargeException("too large"));

        assertSame(rejected, assertThrows(PermanentPublishException.class,
                () -> relay(failing(rejected)).relayOnce()));

        assertEquals(1, count("attempts = 1 AND failures = 1 AND lease_until > now()"));
    }

    @Test
    void anyOtherFailureIsNotCountedAndTheRestIsFreeAtOnce() throws Exception {
        List<UUID> events = insertEvents(2);
        IOException down = new IOException("broker down");

        assertSame(down, assertThrows(IOException.class,
                () -> relay(failing(down)).relayOnce()));

        String first = "event_id = '" + events.get(0) + "'";
        assertEquals(1, count(first + " AND attempts = 1 AND failures = 0 AND lease_until > now()"));
        assertEquals(1, count("NOT " + first
                + " AND attempts = 0 AND lease_until IS NULL AND lease_token IS NULL"));
    }

    @Test
    void aHungPublishTimesOutWithoutAnInterruptAndAFullPoolFailsTheTry() throws Exception {
        insertEvents(PUBLISH_THREADS + 1);
        AtomicBoolean interrupted = new AtomicBoolean();
        OutboxRelay relay = relay(repository, SHORT_PUBLISH_TIMEOUT_MS, event -> {
            try {
                hung.await();
            } catch (InterruptedException e) {
                interrupted.set(true);
            }
        });

        for (int i = 0; i < PUBLISH_THREADS; i++) {
            assertThrows(TimeoutException.class, relay::relayOnce);
        }
        assertThrows(RejectedExecutionException.class, relay::relayOnce);

        assertFalse(interrupted.get(), "a timed out publish may still succeed, so let it run");
        assertEquals(PUBLISH_THREADS + 1, count("attempts = 1 AND failures = 0"));
    }

    @Test
    void theLeaseIsReleasedEvenIfTheFailureCannotBeRecorded() throws Exception {
        insertEvents(2);
        IOException down = new IOException("broker down");
        OutboxRepository cannotRecord = new OutboxRepository() {
            @Override
            public boolean recordFailure(Connection conn, long id, UUID token, boolean counts,
                                         int maxFailures, long baseMs, long maxMs)
                    throws SQLException {
                throw new SQLException("cannot record");
            }
        };

        assertSame(down, assertThrows(IOException.class,
                () -> relay(cannotRecord, PUBLISH_TIMEOUT_MS, failing(down)).relayOnce()));

        assertEquals(2, count("lease_until IS NULL AND lease_token IS NULL"));
    }

    @Test
    void anErrorAlsoReleasesTheLease() throws Exception {
        insertEvents(2);
        OutboxRepository broken = new OutboxRepository() {
            @Override
            public void markPublished(Connection conn, long id) {
                throw new StackOverflowError("injected");
            }
        };

        assertThrows(StackOverflowError.class,
                () -> relay(broken, PUBLISH_TIMEOUT_MS, event -> { }).relayOnce());

        assertEquals(2, count("lease_until IS NULL AND lease_token IS NULL"));
    }

    @Test
    void aLostLeaseIsNeitherPublishedNorRecorded() throws Exception {
        insertEvents(1);
        AtomicBoolean published = new AtomicBoolean();
        RecordSpy takenOver = new RecordSpy() {
            @Override
            public boolean startAttempt(Connection conn, long id, UUID token, long leaseMs) {
                return false;
            }
        };

        assertThrows(IllegalStateException.class, () -> relay(takenOver, PUBLISH_TIMEOUT_MS,
                event -> published.set(true)).relayOnce());

        assertFalse(published.get(), "another relay owns the event now");
        assertFalse(takenOver.recorded);
    }

    @Test
    void aFailedMarkIsNotRecordedAsAPublishFailure() throws Exception {
        insertEvents(1);
        RecordSpy cannotMark = new RecordSpy() {
            @Override
            public void markPublished(Connection conn, long id) throws SQLException {
                throw new SQLException("cannot mark");
            }
        };

        assertThrows(SQLException.class,
                () -> relay(cannotMark, PUBLISH_TIMEOUT_MS, event -> { }).relayOnce());

        assertFalse(cannotMark.recorded, "the event went out");
        assertEquals(1, count("attempts = 1 AND failures = 0 AND lease_token IS NULL"));
    }

    @Test
    void theNextTickRunsAfterOneGotNoConnection() throws Exception {
        insertEvents(1);
        OutboxRelay relay = relay(event -> { });
        try (Connection ignored = dataSource.getConnection()) {
            relay.tick();
            await(() -> waitingForConnection() == 1, "the tick must ask for a connection");
            await(() -> waitingForConnection() == 0, "the tick must give up waiting");
            assertEquals(0, count("attempts > 0"));
        }
        await(() -> {
            relay.tick();
            return count("published_at IS NOT NULL") == 1;
        }, "a later tick must publish the event");
    }

    // ---------- helpers ----------

    /** Notes whether the relay recorded a publish failure. */
    private static class RecordSpy extends OutboxRepository {

        boolean recorded;

        @Override
        public boolean recordFailure(Connection conn, long id, UUID token, boolean counts,
                                     int maxFailures, long baseMs, long maxMs) {
            recorded = true;
            return false;
        }
    }

    private OutboxRelay relay(EventPublisher publisher) {
        return relay(repository, PUBLISH_TIMEOUT_MS, publisher);
    }

    private OutboxRelay relay(OutboxRepository outbox, long publishTimeoutMs,
                              EventPublisher publisher) {
        return new OutboxRelay(new Tx(dataSource, null), outbox, publisher,
                new OutboxRelay.Settings(100, 50, publishTimeoutMs, 30_000, PUBLISH_THREADS, 3,
                        60_000, 60_000));
    }

    private static EventPublisher failing(Exception failure) {
        return event -> {
            throw failure;
        };
    }

    private int waitingForConnection() {
        return dataSource.getHikariPoolMXBean().getThreadsAwaitingConnection();
    }

    private static List<UUID> insertEvents(int n) throws Exception {
        List<UUID> ids = new ArrayList<>();
        try (Connection conn = TestDb.open()) {
            for (int i = 0; i < n; i++) {
                ids.add(new OutboxWriter().write(conn, "test.event", new JsonObject().put("n", i)));
            }
        }
        return ids;
    }

    private static long count(String condition) {
        try (Connection conn = TestDb.open();
             PreparedStatement ps = conn.prepareStatement(
                     "SELECT count(*) FROM outbox WHERE " + condition);
             ResultSet rs = ps.executeQuery()) {
            rs.next();
            return rs.getLong(1);
        } catch (SQLException e) {
            throw new IllegalStateException(e);
        }
    }

    private static void await(BooleanSupplier condition, String message) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (!condition.getAsBoolean()) {
            assertTrue(System.nanoTime() < deadline, message);
            Thread.sleep(5);
        }
    }
}
