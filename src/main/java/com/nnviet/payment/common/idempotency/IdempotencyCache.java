package com.nnviet.payment.common.idempotency;

import com.nnviet.payment.common.Json;
import io.vertx.core.Future;
import io.vertx.redis.client.RedisAPI;
import io.vertx.redis.client.Response;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import tools.jackson.databind.node.ObjectNode;

import java.util.List;
import java.util.Objects;
import java.util.concurrent.TimeUnit;

/**
 * Redis cache of finished responses in front of Postgres. Any Redis failure is a cache miss;
 * correctness never depends on it (the Redis blackout torture scenario proves this).
 */
public class IdempotencyCache {

    private static final Logger log = LoggerFactory.getLogger(IdempotencyCache.class);

    /** Longest a request thread waits for Redis before going on without it. */
    private static final long REDIS_TIMEOUT_MS = 250;

    private final RedisAPI redis;
    private final int ttlSeconds;

    public IdempotencyCache(RedisAPI redis, int ttlSeconds) {
        this.redis = redis;
        this.ttlSeconds = ttlSeconds;
    }

    public record CachedResponse(String requestHash, int status, ObjectNode body) {
    }

    /** Null on a miss, a timeout or any Redis failure. */
    public CachedResponse lookup(String idemKey) {
        try {
            Response response = await(redis.get(key(idemKey)));
            return response == null ? null : decode(response.toString());
        } catch (Exception e) {
            log.debug("idempotency cache lookup degraded to miss: {}", e.toString());
            return null;
        }
    }

    /** Does not wait for Redis and never throws: a failed store only costs a later cache miss. */
    public void store(String idemKey, String requestHash, int status, ObjectNode body) {
        try {
            String value = Json.write(Json.object()
                    .put("h", requestHash)
                    .put("s", status)
                    .set("b", body));
            redis.set(List.of(key(idemKey), value, "EX", String.valueOf(ttlSeconds)))
                    .onFailure(IdempotencyCache::logSkippedStore);
        } catch (RuntimeException e) {
            logSkippedStore(e);
        }
    }

    /** True if Redis answers a ping in time. */
    public boolean isUp() {
        try {
            await(redis.ping(List.of()));
            return true;
        } catch (Exception e) {
            return false;
        }
    }

    private static Response await(Future<Response> reply) throws Exception {
        return reply.toCompletionStage().toCompletableFuture()
                .get(REDIS_TIMEOUT_MS, TimeUnit.MILLISECONDS);
    }

    private static void logSkippedStore(Throwable failure) {
        log.debug("idempotency cache store skipped: {}", failure.toString());
    }

    private static CachedResponse decode(String value) {
        ObjectNode json = Json.parse(value);
        return new CachedResponse(Objects.requireNonNull(json.required("h").stringValue()),
                json.required("s").intValue(), (ObjectNode) json.required("b"));
    }

    private static String key(String idemKey) {
        return "idem:" + idemKey;
    }
}
