package com.nnviet.payment.outbox;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Default publisher: the event stream goes to the log. */
public class LoggingEventPublisher implements EventPublisher {

    private static final Logger log = LoggerFactory.getLogger(LoggingEventPublisher.class);

    @Override
    public void publish(OutboxEvent event) {
        log.info("event published: {}", event.toJson().encode());
    }
}
