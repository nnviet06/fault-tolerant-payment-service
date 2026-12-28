package com.nnviet.payment.common.idempotency;

import com.nnviet.payment.common.Json;
import com.nnviet.payment.common.db.Tx;
import com.nnviet.payment.testsupport.FakeRedis;
import com.nnviet.payment.testsupport.TestDb;
import com.zaxxer.hikari.HikariDataSource;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.node.ObjectNode;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** A broken Redis must never fail or repeat a request, nor hold it past the lookup timeout. */
class IdempotencyServiceTest {

    private static final Duration LIMIT = Duration.ofSeconds(5);
    private static final ObjectNode BODY = Json.object().put("ok", true);

    private final AtomicInteger runs = new AtomicInteger();
    private HikariDataSource dataSource;
    private FakeRedis redis;
    private RedisConnection connection;

    @BeforeEach
    void setUp() throws Exception {
        Assumptions.assumeTrue(TestDb.available(), TestDb.SKIP_MESSAGE);
        TestDb.ensureSchema();
        TestDb.truncateAll();
        dataSource = TestDb.pool(2);
    }

    @AfterEach
    void tearDown() throws Exception {
        stopRedis();
        if (dataSource != null) {
            dataSource.close();
        }
    }

    @Test
    void theResponseDoesNotWaitForTheCacheStore() throws Exception {
        // the best of several runs, so a slow machine cannot look like a wait for Redis
        long bestMs = Long.MAX_VALUE;
        for (int i = 0; i < 10; i++) {
            // lookups miss at once, the store never answers; a new connection every time,
            // because a store without an answer also holds up the next lookup
            IdempotencyService service = service(command ->
                    command.equals("GET") ? FakeRedis.MISS : null);
            long start = System.nanoTime();
            assertTimeoutPreemptively(LIMIT, () -> execute(service));
            bestMs = Math.min(bestMs, TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start));

            long deadline = System.nanoTime() + LIMIT.toNanos();
            while (!redis.received.contains("SET")) {
                assertTrue(System.nanoTime() < deadline, "the store must have been sent");
                Thread.sleep(1);
            }
        }

        assertTrue(bestMs < 200, "must not wait for Redis, took " + bestMs + " ms");
    }

    @Test
    void aHungRedisFallsBackToPostgres() throws Exception {
        IdempotencyService service = service(FakeRedis.HUNG);

        assertFalse(assertTimeoutPreemptively(LIMIT, () -> execute(service)).replayed());
        assertTrue(assertTimeoutPreemptively(LIMIT, () -> execute(service)).replayed(),
                "Postgres must replay the second one");
        assertEquals(1, runs.get());
    }

    @Test
    void aClosedRedisClientCannotFailACommittedRequest() throws Exception {
        IdempotencyService service = service(command -> FakeRedis.OK);
        stopRedis();

        assertFalse(execute(service).replayed());
        assertTrue(execute(service).replayed());
        assertEquals(1, runs.get());
    }

    @Test
    void anUnreadableCachedValueIsAMiss() throws Exception {
        for (String value : List.of("", "null", "[]", "{}", "{\"h\":null,\"s\":201,\"b\":{}}",
                "{\"h\":\"hash-1\",\"s\":\"201\",\"b\":{}}",
                "{\"h\":\"hash-1\",\"s\":201,\"b\":null}")) {
            IdempotencyService service = service(command -> FakeRedis.text(value));
            assertEquals(BODY, execute(service).body(), value);
        }
        assertEquals(1, runs.get());
    }

    private IdempotencyService.IdemOutcome execute(IdempotencyService service) throws Exception {
        return service.execute("key-1", "hash-1", 201, conn -> {
            runs.incrementAndGet();
            return BODY;
        });
    }

    private IdempotencyService service(Function<String, String> answer) throws Exception {
        stopRedis();
        redis = new FakeRedis(0, answer);
        connection = RedisConnection.open(redis.uri());
        return new IdempotencyService(new Tx(dataSource), new IdempotencyRepository(),
                new IdempotencyCache(connection, 60));
    }

    private void stopRedis() throws Exception {
        if (redis != null) {
            connection.close();
            redis.close();
        }
    }
}
