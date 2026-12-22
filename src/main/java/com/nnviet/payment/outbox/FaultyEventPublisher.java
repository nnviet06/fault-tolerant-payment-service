package com.nnviet.payment.outbox;

import io.smallrye.mutiny.Uni;

import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Torture-suite fault injection, built only when PUBLISHER_FAULT is set.
 * "hang-first" blocks the first call for good; "fail-first:N" fails the first N calls;
 * "poison-first" fails every try of the first event it sees, and lets the others through.
 */
public class FaultyEventPublisher implements EventPublisher {

    private enum Mode { HANG_FIRST, FAIL_FIRST, POISON_FIRST }

    private final EventPublisher delegate;
    private final Mode mode;
    private final int faultyCalls;
    private final AtomicInteger calls = new AtomicInteger();
    private final AtomicReference<UUID> poisoned = new AtomicReference<>();
    private final CountDownLatch never = new CountDownLatch(1);

    private FaultyEventPublisher(EventPublisher delegate, Mode mode, int faultyCalls) {
        this.delegate = delegate;
        this.mode = mode;
        this.faultyCalls = faultyCalls;
    }

    public static FaultyEventPublisher wrap(EventPublisher delegate, String spec) {
        if ("hang-first".equals(spec)) {
            return new FaultyEventPublisher(delegate, Mode.HANG_FIRST, 1);
        }
        if ("poison-first".equals(spec)) {
            return new FaultyEventPublisher(delegate, Mode.POISON_FIRST, 0);
        }
        if (spec.startsWith("fail-first:")) {
            int n = Integer.parseInt(spec.substring("fail-first:".length()).trim());
            return new FaultyEventPublisher(delegate, Mode.FAIL_FIRST, n);
        }
        throw new IllegalArgumentException("unknown PUBLISHER_FAULT: " + spec);
    }

    @Override
    public Uni<Void> publish(OutboxEvent event) {
        return Uni.createFrom().deferred(() -> {
            if (mode == Mode.POISON_FIRST) {
                poisoned.compareAndSet(null, event.eventId());
                return event.eventId().equals(poisoned.get())
                        ? Uni.createFrom().failure(new PermanentPublishException(
                                "injected poison event " + event.eventId(), null))
                        : delegate.publish(event);
            }
            int call = calls.incrementAndGet();
            if (call > faultyCalls) {
                return delegate.publish(event);
            }
            if (mode == Mode.HANG_FIRST) {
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
