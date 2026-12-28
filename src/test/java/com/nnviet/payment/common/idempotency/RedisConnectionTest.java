package com.nnviet.payment.common.idempotency;

import com.nnviet.payment.common.Json;
import com.nnviet.payment.testsupport.FakeRedis;
import io.lettuce.core.RedisFuture;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Redis down, back up and hung: commands must never pile up or make a request wait long. */
class RedisConnectionTest {

    @Test
    void startsWithoutRedisAndConnectsOnceItIsUp() throws Exception {
        int port;
        try (FakeRedis reserved = new FakeRedis(0, FakeRedis.HUNG)) {
            port = reserved.port();
        }
        try (RedisConnection redis = RedisConnection.open("redis://127.0.0.1:" + port)) {
            IdempotencyCache cache = new IdempotencyCache(redis, 60);
            assertFalse(cache.isUp());
            assertNull(cache.lookup("key"));

            try (FakeRedis started = new FakeRedis(port, command -> "+PONG\r\n")) {
                awaitTrue(cache::isUp, "must connect in the background");
            }
        }
    }

    @Test
    void commandsFailAtOnceWhileRedisIsDownAndWorkAgainAfterwards() throws Exception {
        FakeRedis first = new FakeRedis(0, command -> "+PONG\r\n");
        try (RedisConnection redis = RedisConnection.open(first.uri())) {
            IdempotencyCache cache = new IdempotencyCache(redis, 60);
            assertTrue(cache.isUp());

            first.close();
            awaitTrue(() -> !redis.commands().getStatefulConnection().isOpen(), "must notice");
            long start = System.nanoTime();
            for (int i = 0; i < 10_000; i++) {
                assertTrue(redis.commands().set("key-" + i, "value").isDone(), "must not be kept");
            }
            long tookMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
            assertTrue(tookMs < 5_000, "took " + tookMs + " ms");

            try (FakeRedis second = new FakeRedis(first.port(), command -> "+PONG\r\n")) {
                awaitTrue(cache::isUp, "must reconnect");
                assertFalse(second.received.contains("SET"), "old commands must not be sent late");
            }
        } finally {
            first.close();
        }
    }

    @Test
    void aHungRedisKeepsAtMostAThousandCommands() throws Exception {
        try (FakeRedis hung = new FakeRedis(0, FakeRedis.HUNG);
             RedisConnection redis = RedisConnection.open(hung.uri())) {
            IdempotencyCache cache = new IdempotencyCache(redis, 60);
            List<RedisFuture<String>> stores = new ArrayList<>();
            for (int i = 0; i < 5_000; i++) {
                stores.add(redis.commands().set("key-" + i, "value"));
            }

            // some are still on their way to the network thread at first
            awaitTrue(() -> kept(stores) <= 1_000, "must refuse the rest");
            assertTrue(kept(stores) > 0, "Redis must still be hung");
            cache.store("key", "hash", 201, Json.object()); // must not throw when full
            assertNull(cache.lookup("key"));
            assertEquals(0, hung.received.stream().filter("GET"::equals).count());
        }
    }

    private static long kept(List<RedisFuture<String>> commands) {
        return commands.stream().filter(command -> !command.isDone()).count();
    }

    private static void awaitTrue(BooleanSupplier condition, String message) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
        while (!condition.getAsBoolean()) {
            assertTrue(System.nanoTime() < deadline, message);
            Thread.sleep(20);
        }
    }
}
