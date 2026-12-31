package com.nnviet.payment.outbox;

import com.nnviet.payment.common.Json;
import com.nnviet.payment.common.id.Ids;
import tools.jackson.databind.node.ObjectNode;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.List;
import java.util.UUID;

/**
 * Inserts the event in the caller's transaction, so the event and the movement commit together.
 * No movement without its event, no event without its movement.
 */
public class OutboxWriter {

    private static final String INSERT =
            "INSERT INTO outbox (event_id, event_type, payload) VALUES (?, ?, ?::jsonb)";

    public UUID write(Connection conn, String eventType, ObjectNode payload) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(INSERT)) {
            UUID eventId = bind(ps, eventType, payload);
            ps.executeUpdate();
            return eventId;
        }
    }

    /** One event per payload, all in one JDBC batch. */
    public void writeAll(Connection conn, String eventType, List<ObjectNode> payloads)
            throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(INSERT)) {
            for (ObjectNode payload : payloads) {
                bind(ps, eventType, payload);
                ps.addBatch();
            }
            ps.executeBatch();
        }
    }

    private static UUID bind(PreparedStatement ps, String eventType, ObjectNode payload)
            throws SQLException {
        UUID eventId = Ids.newId();
        ps.setObject(1, eventId);
        ps.setString(2, eventType);
        ps.setString(3, Json.write(payload));
        return eventId;
    }
}
