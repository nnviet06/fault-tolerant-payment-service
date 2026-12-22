package com.nnviet.payment.outbox;

import org.apache.kafka.common.errors.AuthorizationException;
import org.apache.kafka.common.errors.RecordTooLargeException;
import org.junit.jupiter.api.Test;

import java.util.concurrent.CompletionException;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeoutException;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Which publish failures count toward setting an event aside. */
class OutboxRelayTest {

    @Test
    void onlyAPermanentFailureCounts() {
        assertTrue(OutboxRelay.countsAgainstEvent(permanent()));
        assertTrue(OutboxRelay.countsAgainstEvent(new CompletionException(permanent())),
                "found through a wrapping exception");
    }

    @Test
    void failuresOutsideTheEventDoNotCount() {
        // bad credentials: every event fails, so none is to blame
        assertFalse(OutboxRelay.countsAgainstEvent(new AuthorizationException("denied")));
        // the relay's own publish timeout
        assertFalse(OutboxRelay.countsAgainstEvent(new TimeoutException()));
        // every publish thread busy: the event was never sent
        assertFalse(OutboxRelay.countsAgainstEvent(new RejectedExecutionException()));
        assertFalse(OutboxRelay.countsAgainstEvent(new IllegalStateException("unknown")));
    }

    private static PermanentPublishException permanent() {
        return new PermanentPublishException("rejected", new RecordTooLargeException("too large"));
    }
}
