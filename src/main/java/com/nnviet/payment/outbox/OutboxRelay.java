package com.nnviet.payment.outbox;

import com.nnviet.payment.common.chaos.Chaos;
import com.nnviet.payment.common.db.Tx;
import com.nnviet.payment.common.id.Ids;
import io.vertx.core.json.JsonObject;
import io.vertx.mutiny.core.Vertx;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.SynchronousQueue;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Leases a batch of unsent rows, then publishes them one by one with no transaction open.
 * Each try is counted before it runs; the relay waits for a publish up to a timeout. A failed event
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
    // one thread runs the whole tick, so waiting for a publish holds no db worker
    private final ExecutorService relayThread =
            Executors.newSingleThreadExecutor(daemonThreads("outbox-relay-"));
    private final ExecutorService publishThreads;
    private final AtomicBoolean inFlight = new AtomicBoolean(false);

    public OutboxRelay(Tx tx, OutboxRepository repository, EventPublisher publisher,
                       Settings settings) {
        this.tx = tx;
        this.repository = repository;
        this.publisher = publisher;
        this.settings = settings;
        // no queue: with every thread stuck, a publish fails at once instead of waiting forever
        this.publishThreads = new ThreadPoolExecutor(
                settings.publishThreads(), settings.publishThreads(), 0, TimeUnit.MILLISECONDS,
                new SynchronousQueue<>(), daemonThreads("outbox-publish-"));
    }

    private static ThreadFactory daemonThreads(String prefix) {
        AtomicInteger threadNo = new AtomicInteger();
        return r -> {
            Thread t = new Thread(r, prefix + threadNo.incrementAndGet());
            t.setDaemon(true);
            return t;
        };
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
        relayThread.execute(() -> {
            try {
                int published = relayOnce();
                if (published > 0) {
                    log.debug("relay published {} event(s)", published);
                }
            } catch (Throwable failure) {
                log.warn("relay tick stopped, the rest of the batch waits for the next one: {}",
                        failure.toString());
            } finally {
                inFlight.set(false);
            }
        });
    }

    /** Publishes one batch and returns its size; throws at the first event that fails. */
    int relayOnce() throws Exception {
        UUID token = Ids.newId();
        List<OutboxRepository.PendingEvent> claimed = tx.runBlocking(conn -> repository.claim(
                conn, settings.batchSize(), token, settings.leaseMs()));
        try {
            for (OutboxRepository.PendingEvent p : claimed) {
                relayEvent(p, token);
            }
        } catch (Throwable failure) {
            // stop at the first failure: the publisher is likely down, so the
            // rest waits for the next tick instead of piling more calls on it
            bestEffort(() -> releaseUnsent(claimed, token));
            throw failure;
        }
        return claimed.size();
    }

    private void relayEvent(OutboxRepository.PendingEvent p, UUID token) throws Exception {
        boolean owned = tx.runBlocking(
                conn -> repository.startAttempt(conn, p.id(), token, settings.leaseMs()));
        if (!owned) {
            throw new IllegalStateException("lease on outbox row " + p.id() + " was taken over");
        }
        try {
            publishBounded(p);
        } catch (Throwable failure) {
            // only a failed publish is recorded, not a lost lease or a
            // failed mark after the event went out
            bestEffort(() -> recordFailure(p, token, failure));
            throw failure;
        }
        Chaos.point(Chaos.RELAY_AFTER_PUBLISH_BEFORE_MARK);
        tx.runBlocking(conn -> {
            repository.markPublished(conn, p.id());
            return null;
        });
    }

    @FunctionalInterface
    private interface Cleanup {
        void run() throws Exception;
    }

    /** Logs the cleanup's own error, so the failure being handled is the one thrown. */
    private static void bestEffort(Cleanup cleanup) {
        try {
            cleanup.run();
        } catch (Throwable e) {
            log.warn("outbox cleanup after a failure failed too: {}", e.toString());
        }
    }

    /** Publishes on its own pool and stops waiting after the timeout. */
    private void publishBounded(OutboxRepository.PendingEvent p) throws Exception {
        OutboxEvent event = new OutboxEvent(
                p.eventId(), p.eventType(), new JsonObject(p.payloadJson()));
        Future<?> sent = publishThreads.submit(() -> {
            publisher.publish(event);
            return null;
        });
        try {
            // on timeout the publish is left running, not interrupted: it may still succeed
            sent.get(settings.publishTimeoutMs(), TimeUnit.MILLISECONDS);
        } catch (ExecutionException e) {
            throw e.getCause() instanceof Exception cause ? cause : e;
        }
    }

    private void recordFailure(OutboxRepository.PendingEvent p, UUID token, Throwable failure)
            throws Exception {
        boolean counts = countsAgainstEvent(failure);
        if (!counts) {
            // the only trace of an event retried for good, e.g. a long outage or a bad config
            log.warn("outbox event {} failed try {}, will retry: {}",
                    p.eventId(), p.attempts() + 1, failure.toString());
        }
        boolean setAside = tx.runBlocking(conn -> repository.recordFailure(
                conn, p.id(), token, counts, settings.maxAttempts(),
                settings.retryBaseMs(), settings.retryMaxMs()));
        if (setAside) {
            log.warn("outbox event {} set aside after {} failed tries",
                    p.eventId(), settings.maxAttempts());
        }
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

    private void releaseUnsent(List<OutboxRepository.PendingEvent> claimed, UUID token)
            throws Exception {
        List<Long> ids = claimed.stream().map(OutboxRepository.PendingEvent::id).toList();
        tx.runBlocking(conn -> {
            repository.release(conn, ids, token);
            return null;
        });
    }
}
