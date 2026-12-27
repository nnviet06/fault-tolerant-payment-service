package com.nnviet.payment.outbox;

import com.nnviet.payment.common.Json;
import tools.jackson.databind.node.ObjectNode;

import java.util.UUID;

/**
 * Event sent to publishers. Delivery is at-least-once, so consumers dedup by eventId.
 */
public record OutboxEvent(UUID eventId, String eventType, ObjectNode payload) {

    public ObjectNode toJson() {
        return Json.object()
                .put("eventId", eventId.toString())
                .put("eventType", eventType)
                .set("payload", payload);
    }
}
