package com.nnviet.payment.outbox;

import com.nnviet.payment.common.chaos.Chaos;
import com.nnviet.payment.common.db.Tx;
import com.nnviet.payment.common.id.Ids;
import io.smallrye.mutiny.Uni;
import io.vertx.core.json.JsonObject;
import io.vertx.mutiny.core.Vertx;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.UUID;
import java.util.concurrent.SynchronousQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Leases a batch of unsent rows, then publishes them one by one with no transaction open.
 * Each try is counted before it runs; a publish is cut off after a timeout. A failed event
 * waits longer after each try. Only failures the publisher blames on the event count toward
 * setting it aside; a down broker is retried for good. At-least-once: a crash or failure
 * leaves the row unsent, and it goes out again once its lease is free.
 */
public class OutboxRelay {

    /**
     * Relay tuning; checked at boot so a bad value fails fast.
     * maxAttempts limits the failures the event caused, not every try.
     */
    public record Settings(long intervalMs, int batchSize, long publishTimeoutMs, long leaseMs,
                           int publishThreads, int maxAttempts, long retryBaseMs,
                           long retryMaxMs) {

        public Settings {
            if (leaseMs <= publishTimeoutMs) {
                throw new IllegalArgumentException("relay lease (" + leaseMs
                        + " ms) must be longer than the publish timeout (" + publishTimeoutMs
                        + " ms)");
            }
            if (publishThreads < 2) {
                // a hung publish keeps its thread, so the retry needs another one
                throw new IllegalArgumentException("relay needs at least 2 publish threads");
            }
            if (maxAttempts < 1) {
                throw new IllegalArgumentException("relay max attempts must be at least 1");
            }
            if (retryBaseMs <= 0 || retryBaseMs > retryMaxMs) {
                throw new IllegalArgumentException("relay retry wait needs 0 < base ("
                        + retryBaseMs + " ms) <= max (" + retryMaxMs + " ms)");
            }
        }
    }

    private static final Logger log = LoggerFactory.getLogger(OutboxRelay.class);

    private final Tx tx;
    private final OutboxRepository repository;
    private final EventPublisher publisher;
    private final Settings settings;
    private final ThreadPoolExecutor publishThreads;
    private final AtomicBoolean inFlight = new AtomicBoolean(false);

    public OutboxRelay(Tx tx, OutboxRepository repository, EventPublisher publisher,
                       Settings settings) {
        this.tx = tx;
        this.repository = repository;
        this.publisher = publisher;
        this.settings = settings;
        // no queue: with every thread stuck, a publish fails at once instead of waiting forever
        AtomicInteger threadNo = new AtomicInteger();
        this.publishThreads = new ThreadPoolExecutor(
                settings.publishThreads(), settings.publishThreads(), 0, TimeUnit.MILLISECONDS,
                new SynchronousQueue<>(),
                r -> {
                    Thread t = new Thread(r, "outbox-publish-" + threadNo.incrementAndGet());
                    t.setDaemon(true);
                    return t;
                });
    }

    public void start(Vertx vertx) {
        vertx.setPeriodic(settings.intervalMs(), timerId -> tick());
        log.info("outbox relay started: {}", settings);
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
                    log.warn("relay tick stopped, the rest of the batch waits for the next one: {}",
                            failure.toString());
                });
    }

    Uni<Integer> relayOnce() {
        UUID token = Ids.newId();
        return tx.inTx(conn -> repository.claim(
                        conn, settings.batchSize(), token, settings.leaseMs()))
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
        return tx.inTx(conn -> repository.startAttempt(conn, p.id(), token, settings.leaseMs()))
                .chain(owned -> {
                    if (!owned) {
                        return Uni.createFrom().failure(new IllegalStateException(
                                "lease on outbox row " + p.id() + " was taken over"));
                    }
                    return publishBounded(p)
                            // only a failed publish is recorded, not a lost lease or a
                            // failed mark after the event went out
                            .onFailure().call(failure -> recordFailure(p, token, failure))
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
                .orTimeout(settings.publishTimeoutMs(), TimeUnit.MILLISECONDS));
    }

    private Uni<Boolean> recordFailure(OutboxRepository.PendingEvent p, UUID token,
                                       Throwable failure) {
        boolean counts = countsAgainstEvent(failure);
        if (!counts) {
            // the only trace of an event retried for good, e.g. a long outage or a bad config
            log.warn("outbox event {} failed try {}, will retry: {}",
                    p.eventId(), p.attempts() + 1, failure.toString());
        }
        return tx.inTx(conn -> repository.recordFailure(conn, p.id(), token, counts,
                        settings.maxAttempts(), settings.retryBaseMs(), settings.retryMaxMs()))
                .invoke(setAside -> {
                    if (setAside) {
                        log.warn("outbox event {} set aside after {} failed tries",
                                p.eventId(), settings.maxAttempts());
                    }
                });
    }

    /** True only for PermanentPublishException, looked for through any wrapping exceptions. */
    static boolean countsAgainstEvent(Throwable failure) {
        for (Throwable t = failure; t != null; t = t.getCause()) {
            if (t instanceof PermanentPublishException) {
                return true;
            }
        }
        return false;
    }

    private Uni<Void> releaseUnsent(List<OutboxRepository.PendingEvent> claimed, UUID token) {
        List<Long> ids = claimed.stream().map(OutboxRepository.PendingEvent::id).toList();
        return tx.inTx(conn -> {
            repository.release(conn, ids, token);
            return null;
        });
    }
}
