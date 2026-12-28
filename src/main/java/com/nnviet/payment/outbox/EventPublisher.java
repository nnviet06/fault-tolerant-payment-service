package com.nnviet.payment.outbox;

/**
 * Where the relay sends events: Kafka, a file (torture sink) or the log.
 * publish blocks and returns only once the event is safely handed off. It throws
 * PermanentPublishException when the event itself is at fault; any other failure is retried.
 */
public interface EventPublisher {

    void publish(OutboxEvent event) throws Exception;
}
