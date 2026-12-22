package com.nnviet.payment.outbox;

import io.smallrye.mutiny.Uni;

/**
 * Where the relay sends events: Kafka, a file (torture sink) or the log.
 * The Uni completes only once the event is safely handed off. Fail with
 * PermanentPublishException when the event itself is at fault; any other failure is retried.
 */
public interface EventPublisher {

    Uni<Void> publish(OutboxEvent event);
}
