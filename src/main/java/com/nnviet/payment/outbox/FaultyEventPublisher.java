package com.nnviet.payment.outbox;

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
    public void publish(OutboxEvent event) throws Exception {
        if (mode == Mode.POISON_FIRST) {
            poisoned.compareAndSet(null, event.eventId());
            if (event.eventId().equals(poisoned.get())) {
                throw new PermanentPublishException(
                        "injected poison event " + event.eventId(), null);
            }
            delegate.publish(event);
            return;
        }
        int call = calls.incrementAndGet();
        if (call > faultyCalls) {
            delegate.publish(event);
            return;
        }
        if (mode == Mode.HANG_FIRST) {
            never.await();
        }
        throw new IllegalStateException("injected publish fault, call " + call);
    }
}
