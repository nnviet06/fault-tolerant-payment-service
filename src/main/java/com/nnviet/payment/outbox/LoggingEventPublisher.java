package com.nnviet.payment.outbox;

import com.nnviet.payment.common.Json;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Default publisher: the event stream goes to the log. */
public class LoggingEventPublisher implements EventPublisher {

    private static final Logger log = LoggerFactory.getLogger(LoggingEventPublisher.class);

    @Override
    public void publish(OutboxEvent event) {
        log.info("event published: {}", Json.write(event.toJson()));
    }
}
