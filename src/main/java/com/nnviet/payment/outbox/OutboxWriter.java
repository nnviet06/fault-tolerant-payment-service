package com.nnviet.payment.outbox;

import com.nnviet.payment.common.Json;
import com.nnviet.payment.common.id.Ids;
import tools.jackson.databind.node.ObjectNode;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.UUID;

/**
 * Inserts the event in the caller's transaction, so the event and the movement commit together.
 * No movement without its event, no event without its movement.
 */
public class OutboxWriter {

    public UUID write(Connection conn, String eventType, ObjectNode payload) throws SQLException {
        UUID eventId = Ids.newId();
        try (PreparedStatement ps = conn.prepareStatement(
                "INSERT INTO outbox (event_id, event_type, payload) VALUES (?, ?, ?::jsonb)")) {
            ps.setObject(1, eventId);
            ps.setString(2, eventType);
            ps.setString(3, Json.write(payload));
            ps.executeUpdate();
        }
        return eventId;
    }
}
