package com.nnviet.payment.common.idempotency;

import com.nnviet.payment.common.Json;
import com.nnviet.payment.common.db.Tx;
import com.nnviet.payment.testsupport.TestDb;
import com.zaxxer.hikari.HikariDataSource;
import io.vertx.core.Future;
import io.vertx.core.Promise;
import io.vertx.redis.client.Command;
import io.vertx.redis.client.RedisAPI;
import io.vertx.redis.client.Response;
import io.vertx.redis.client.ResponseType;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.node.ObjectNode;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** A broken Redis must never fail or repeat a request, nor hold it past the lookup timeout. */
class IdempotencyServiceTest {

    private static final Duration LIMIT = Duration.ofSeconds(5);
    private static final ObjectNode BODY = Json.object().put("ok", true);

    private final AtomicInteger runs = new AtomicInteger();
    private final AtomicInteger stores = new AtomicInteger();
    private HikariDataSource dataSource;

    @BeforeEach
    void setUp() throws Exception {
        Assumptions.assumeTrue(TestDb.available(), TestDb.SKIP_MESSAGE);
        TestDb.ensureSchema();
        TestDb.truncateAll();
        dataSource = TestDb.pool(2);
    }

    @AfterEach
    void tearDown() {
        if (dataSource != null) {
            dataSource.close();
        }
    }

    @Test
    void theResponseDoesNotWaitForTheCacheStore() throws Exception {
        // lookups miss at once; the store never answers
        IdempotencyService service = service(command ->
                command == Command.GET ? Future.succeededFuture() : Promise.<Response>promise().future());

        // the best of several runs, so a slow machine cannot look like a wait for Redis
        long bestMs = Long.MAX_VALUE;
        for (int i = 0; i < 10; i++) {
            long start = System.nanoTime();
            assertTimeoutPreemptively(LIMIT, () -> execute(service));
            bestMs = Math.min(bestMs, TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start));
        }

        assertEquals(10, stores.get(), "every store must have been sent");
        assertTrue(bestMs < 200, "must not wait for Redis, took " + bestMs + " ms");
    }

    @Test
    void aHungRedisFallsBackToPostgres() throws Exception {
        IdempotencyService service = service(command -> Promise.<Response>promise().future());

        assertFalse(assertTimeoutPreemptively(LIMIT, () -> execute(service)).replayed());
        assertTrue(assertTimeoutPreemptively(LIMIT, () -> execute(service)).replayed(),
                "Postgres must replay the second one");
        assertEquals(1, runs.get());
    }

    @Test
    void aRedisClientThatThrowsCannotFailACommittedRequest() throws Exception {
        IdempotencyService service = service(command -> {
            throw new IllegalStateException("client closed");
        });

        assertFalse(execute(service).replayed());
        assertTrue(execute(service).replayed());
        assertEquals(1, runs.get());
    }

    @Test
    void anUnreadableCachedValueIsAMiss() throws Exception {
        for (String value : List.of("", "null", "[]", "{}", "{\"h\":null,\"s\":201,\"b\":{}}",
                "{\"h\":\"hash-1\",\"s\":\"201\",\"b\":{}}", "{\"h\":\"hash-1\",\"s\":201,\"b\":null}")) {
            IdempotencyService service = service(command -> Future.succeededFuture(text(value)));
            assertEquals(BODY, execute(service).body(), value);
        }
        assertEquals(1, runs.get());
    }

    private static Response text(String value) {
        return new Response() {
            @Override
            public ResponseType type() {
                return ResponseType.BULK;
            }

            @Override
            public String toString() {
                return value;
            }
        };
    }

    private IdempotencyService.IdemOutcome execute(IdempotencyService service) throws Exception {
        return service.execute("key-1", "hash-1", 201, conn -> {
            runs.incrementAndGet();
            return BODY;
        });
    }

    private interface Answer {
        Future<Response> to(Command command);
    }

    private IdempotencyService service(Answer answer) {
        RedisAPI redis = new RedisAPI() {
            @Override
            public Future<Response> send(Command command, String... args) {
                if (command == Command.SET) {
                    stores.incrementAndGet();
                }
                return answer.to(command);
            }

            @Override
            public void close() {
            }
        };
        return new IdempotencyService(new Tx(dataSource), new IdempotencyRepository(),
                new IdempotencyCache(redis, 60));
    }
}
