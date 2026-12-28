package com.nnviet.payment.common.idempotency;

import io.lettuce.core.ClientOptions;
import io.lettuce.core.RedisClient;
import io.lettuce.core.RedisURI;
import io.lettuce.core.api.StatefulRedisConnection;
import io.lettuce.core.api.async.RedisAsyncCommands;
import io.lettuce.core.codec.StringCodec;
import io.lettuce.core.resource.ClientResources;
import io.lettuce.core.resource.Delay;

import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

/**
 * The one Redis connection, kept open in the background, so the service also starts and runs
 * without Redis. Commands fail at once while Redis is down.
 */
public class RedisConnection implements AutoCloseable {

    /** Unanswered commands kept; the next ones fail at once, so a hung Redis cannot fill memory. */
    private static final int MAX_UNANSWERED = 1_000;
    private static final Duration RETRY_DELAY = Duration.ofSeconds(1);
    private static final Duration CONNECT_TIMEOUT = Duration.ofSeconds(1);

    private final ClientResources resources =
            ClientResources.builder().reconnectDelay(Delay.constant(RETRY_DELAY)).build();
    private final RedisClient client = RedisClient.create(resources);
    private final RedisURI uri;
    private final CompletableFuture<Void> firstAttempt = new CompletableFuture<>();
    private volatile StatefulRedisConnection<String, String> connection;
    private volatile boolean closed;

    private RedisConnection(String uri) {
        this.uri = RedisURI.create(uri);
        this.uri.setTimeout(CONNECT_TIMEOUT);
        client.setOptions(ClientOptions.builder()
                // Lettuce would keep commands for a dead Redis and send them when it is back
                .disconnectedBehavior(ClientOptions.DisconnectedBehavior.REJECT_COMMANDS)
                .requestQueueSize(MAX_UNANSWERED)
                .build());
    }

    /** Waits a moment for the first connection, so a working Redis is used from the first request. */
    public static RedisConnection open(String uri) {
        RedisConnection redis = new RedisConnection(uri);
        redis.connect();
        redis.firstAttempt.completeOnTimeout(null, CONNECT_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)
                .join();
        return redis;
    }

    // Lettuce reconnects by itself only after the first connection worked
    private void connect() {
        client.connectAsync(StringCodec.UTF8, uri).whenComplete((opened, failure) -> {
            if (failure == null) {
                connection = opened;
            } else if (!closed) {
                resources.eventExecutorGroup().schedule(
                        this::connect, RETRY_DELAY.toMillis(), TimeUnit.MILLISECONDS);
            }
            firstAttempt.complete(null);
        });
    }

    /** Throws if Redis has not been reached yet. */
    public RedisAsyncCommands<String, String> commands() {
        StatefulRedisConnection<String, String> current = connection;
        if (current == null) {
            throw new IllegalStateException("not connected to Redis yet");
        }
        return current.async();
    }

    @Override
    public void close() {
        closed = true;
        client.shutdown(Duration.ZERO, CONNECT_TIMEOUT);
        resources.shutdown(0, CONNECT_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
    }
}
