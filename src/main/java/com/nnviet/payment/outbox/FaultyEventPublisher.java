package com.nnviet.payment.outbox;

import io.smallrye.mutiny.Uni;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Torture-suite fault injection, built only when PUBLISHER_FAULT is set: the first calls hang or fail.
 * "hang-first" blocks the calling thread for good; "fail-first:N" makes the first N calls fail.
 */
public class FaultyEventPublisher implements EventPublisher {

    private final EventPublisher delegate;
    private final boolean hang;
    private final int faultyCalls;
    private final AtomicInteger calls = new AtomicInteger();
    private final CountDownLatch never = new CountDownLatch(1);

    private FaultyEventPublisher(EventPublisher delegate, boolean hang, int faultyCalls) {
        this.delegate = delegate;
        this.hang = hang;
        this.faultyCalls = faultyCalls;
    }

    public static FaultyEventPublisher wrap(EventPublisher delegate, String spec) {
        if ("hang-first".equals(spec)) {
            return new FaultyEventPublisher(delegate, true, 1);
        }
        if (spec.startsWith("fail-first:")) {
            int n = Integer.parseInt(spec.substring("fail-first:".length()).trim());
            return new FaultyEventPublisher(delegate, false, n);
        }
        throw new IllegalArgumentException("unknown PUBLISHER_FAULT: " + spec);
    }

    @Override
    public Uni<Void> publish(OutboxEvent event) {
        return Uni.createFrom().deferred(() -> {
            int call = calls.incrementAndGet();
            if (call > faultyCalls) {
                return delegate.publish(event);
            }
            if (hang) {
                // blocks for real, like a synchronous publisher stuck on I/O
                try {
                    never.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
            return Uni.createFrom().failure(
                    new IllegalStateException("injected publish fault, call " + call));
        });
    }
}
