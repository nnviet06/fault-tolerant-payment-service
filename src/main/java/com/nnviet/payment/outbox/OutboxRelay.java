package com.nnviet.payment.outbox;

import com.nnviet.payment.common.chaos.Chaos;
import com.nnviet.payment.common.db.Tx;
import com.nnviet.payment.common.id.Ids;
import io.smallrye.mutiny.Uni;
import io.vertx.core.json.JsonObject;
import io.vertx.mutiny.core.Vertx;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.SynchronousQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Leases a batch of unsent rows, then publishes them one by one with no transaction open.
 * Each try is counted before it runs; a publish is cut off after a timeout. At-least-once:
 * a crash or failure leaves the row unsent, and it goes out again once its lease is free.
 */
public class OutboxRelay {

    private static final Logger log = LoggerFactory.getLogger(OutboxRelay.class);

    private final Tx tx;
    private final OutboxRepository repository;
    private final EventPublisher publisher;
    private final long intervalMs;
    private final int batchSize;
    private final Duration publishTimeout;
    private final long leaseMs;
    private final ThreadPoolExecutor publishThreads;
    private final AtomicBoolean inFlight = new AtomicBoolean(false);

    public OutboxRelay(Tx tx, OutboxRepository repository, EventPublisher publisher,
                       long intervalMs, int batchSize,
                       long publishTimeoutMs, long leaseMs, int publishThreadCount) {
        if (leaseMs <= publishTimeoutMs) {
            throw new IllegalArgumentException("relay lease (" + leaseMs
                    + " ms) must be longer than the publish timeout (" + publishTimeoutMs + " ms)");
        }
        if (publishThreadCount < 2) {
            // a hung publish keeps its thread, so the retry needs another one
            throw new IllegalArgumentException("relay needs at least 2 publish threads");
        }
        this.tx = tx;
        this.repository = repository;
        this.publisher = publisher;
        this.intervalMs = intervalMs;
        this.batchSize = batchSize;
        this.publishTimeout = Duration.ofMillis(publishTimeoutMs);
        this.leaseMs = leaseMs;
        // no queue: with every thread stuck, a publish fails at once instead of waiting forever
        AtomicInteger threadNo = new AtomicInteger();
        this.publishThreads = new ThreadPoolExecutor(
                publishThreadCount, publishThreadCount, 0, TimeUnit.MILLISECONDS,
                new SynchronousQueue<>(),
                r -> {
                    Thread t = new Thread(r, "outbox-publish-" + threadNo.incrementAndGet());
                    t.setDaemon(true);
                    return t;
                });
    }

    public void start(Vertx vertx) {
        vertx.setPeriodic(intervalMs, timerId -> tick());
        log.info("outbox relay started (every {} ms, batch {}, publish timeout {} ms, lease {} ms)",
                intervalMs, batchSize, publishTimeout.toMillis(), leaseMs);
    }

    void tick() {
        // skip a tick rather than pile up if the previous one is still running
        if (!inFlight.compareAndSet(false, true)) {
            return;
        }
        relayOnce().subscribe().with(
                published -> {
                    inFlight.set(false);
                    if (published > 0) {
                        log.debug("relay published {} event(s)", published);
                    }
                },
                failure -> {
                    inFlight.set(false);
                    log.warn("relay tick stopped, unsent events will be retried: {}",
                            failure.toString());
                });
    }

    Uni<Integer> relayOnce() {
        UUID token = Ids.newId();
        return tx.inTx(conn -> repository.claim(conn, batchSize, token, leaseMs))
                .chain(claimed -> publishFrom(claimed, 0, token)
                        // stop at the first failure: the publisher is likely down, so the
                        // rest waits for the next tick instead of piling more calls on it
                        .onFailure().call(failure -> releaseUnsent(claimed, token)));
    }

    private Uni<Integer> publishFrom(List<OutboxRepository.PendingEvent> claimed, int index,
                                     UUID token) {
        if (index == claimed.size()) {
            return Uni.createFrom().item(index);
        }
        OutboxRepository.PendingEvent p = claimed.get(index);
        return tx.inTx(conn -> repository.startAttempt(conn, p.id(), token, leaseMs))
                .chain(owned -> {
                    if (!owned) {
                        return Uni.createFrom().failure(new IllegalStateException(
                                "lease on outbox row " + p.id() + " was taken over"));
                    }
                    return publishBounded(p)
                            .invoke(() -> Chaos.point(Chaos.RELAY_AFTER_PUBLISH_BEFORE_MARK))
                            .chain(() -> tx.inTx(conn -> {
                                repository.markPublished(conn, p.id());
                                return null;
                            }))
                            .chain(() -> publishFrom(claimed, index + 1, token));
                });
    }

    /** Publishes off the db-worker pool, so a stuck publisher holds no DB thread or connection. */
    private Uni<Void> publishBounded(OutboxRepository.PendingEvent p) {
        OutboxEvent event = new OutboxEvent(
                p.eventId(), p.eventType(), new JsonObject(p.payloadJson()));
        // orTimeout, not ifNoItem: ifNoItem starts its clock only once the publisher has
        // subscribed, so a publisher that blocks while subscribing would never time out
        return Uni.createFrom().completionStage(() -> publisher.publish(event)
                .runSubscriptionOn(publishThreads)
                .subscribeAsCompletionStage()
                .orTimeout(publishTimeout.toMillis(), TimeUnit.MILLISECONDS));
    }

    private Uni<Void> releaseUnsent(List<OutboxRepository.PendingEvent> claimed, UUID token) {
        List<Long> ids = claimed.stream().map(OutboxRepository.PendingEvent::id).toList();
        return tx.inTx(conn -> {
            repository.release(conn, ids, token);
            return null;
        });
    }
}
