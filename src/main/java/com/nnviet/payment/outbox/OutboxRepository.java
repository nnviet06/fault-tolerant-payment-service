package com.nnviet.payment.outbox;

import java.sql.Array;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.UUID;

/** Outbox table access for the relay. Each method is one short statement; the caller commits. */
public class OutboxRepository {

    public record PendingEvent(long id, UUID eventId, String eventType, String payloadJson,
                               int attempts) {
    }

    /**
     * Leases a batch of unsent, not set-aside rows that no live lease holds, oldest first.
     * SKIP LOCKED lets two relays claiming at once take different rows.
     */
    public List<PendingEvent> claim(Connection conn, int limit, UUID token, long leaseMs)
            throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(
                "UPDATE outbox SET lease_token = ?, "
                        + "lease_until = now() + ?::float8 * interval '1 millisecond' "
                        + "WHERE id IN (SELECT id FROM outbox "
                        + "WHERE published_at IS NULL AND dead_at IS NULL "
                        + "AND (lease_until IS NULL OR lease_until < now()) "
                        + "ORDER BY id LIMIT ? FOR UPDATE SKIP LOCKED) "
                        + "RETURNING id, event_id, event_type, payload::text AS payload, attempts")) {
            ps.setObject(1, token);
            ps.setLong(2, leaseMs);
            ps.setInt(3, limit);
            try (ResultSet rs = ps.executeQuery()) {
                List<PendingEvent> events = new ArrayList<>();
                while (rs.next()) {
                    events.add(new PendingEvent(
                            rs.getLong("id"),
                            rs.getObject("event_id", UUID.class),
                            rs.getString("event_type"),
                            rs.getString("payload"),
                            rs.getInt("attempts")));
                }
                // RETURNING has no order
                events.sort(Comparator.comparingLong(PendingEvent::id));
                return events;
            }
        }
    }

    /**
     * Counts a try and renews the lease, if this claim still owns the row.
     * False means another relay took it over: do not publish.
     */
    public boolean startAttempt(Connection conn, long id, UUID token, long leaseMs)
            throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(
                "UPDATE outbox SET attempts = attempts + 1, "
                        + "lease_until = now() + ?::float8 * interval '1 millisecond' "
                        + "WHERE id = ? AND lease_token = ? AND published_at IS NULL")) {
            ps.setLong(1, leaseMs);
            ps.setLong(2, id);
            ps.setObject(3, token);
            return ps.executeUpdate() == 1;
        }
    }

    /**
     * Marks sent whoever holds the lease: the event went out, so retrying it would only duplicate.
     * Clears dead_at too, in case another relay set it aside meanwhile.
     */
    public void markPublished(Connection conn, long id) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(
                "UPDATE outbox SET published_at = now(), dead_at = NULL, "
                        + "lease_until = NULL, lease_token = NULL "
                        + "WHERE id = ? AND published_at IS NULL")) {
            ps.setLong(1, id);
            ps.executeUpdate();
        }
    }

    /**
     * Records a failed try, if this claim still owns the row. The row waits
     * base * 2^(attempts-1) ms, capped at maxMs, before it can be claimed again. A counted
     * failure adds to failures, and the one reaching maxFailures sets the row aside instead.
     * Returns true if it was set aside.
     */
    public boolean recordFailure(Connection conn, long id, UUID token, boolean counts,
                                 int maxFailures, long baseMs, long maxMs) throws SQLException {
        // SET reads the old failures, hence the + 1
        String setAside = "(? AND failures + 1 >= ?)";
        try (PreparedStatement ps = conn.prepareStatement(
                "UPDATE outbox SET "
                        + "failures = failures + CASE WHEN ? THEN 1 ELSE 0 END, "
                        + "dead_at = CASE WHEN " + setAside + " THEN now() END, "
                        + "lease_until = CASE WHEN " + setAside + " THEN NULL "
                        // exponent capped first, so a large attempt count cannot overflow
                        + "ELSE now() + least(?::float8 * power(2, greatest(least(attempts - 1, 30), 0)), "
                        + "?::float8) * interval '1 millisecond' END, "
                        + "lease_token = NULL "
                        + "WHERE id = ? AND lease_token = ? AND published_at IS NULL "
                        + "RETURNING dead_at IS NOT NULL")) {
            ps.setBoolean(1, counts);
            ps.setBoolean(2, counts);
            ps.setInt(3, maxFailures);
            ps.setBoolean(4, counts);
            ps.setInt(5, maxFailures);
            ps.setLong(6, baseMs);
            ps.setLong(7, maxMs);
            ps.setLong(8, id);
            ps.setObject(9, token);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() && rs.getBoolean(1);
            }
        }
    }

    /** Drops this claim's lease on rows still unsent, so the next tick can retry them. */
    public void release(Connection conn, List<Long> ids, UUID token) throws SQLException {
        Array idArray = conn.createArrayOf("bigint", ids.toArray());
        try (PreparedStatement ps = conn.prepareStatement(
                "UPDATE outbox SET lease_until = NULL, lease_token = NULL "
                        + "WHERE id = ANY(?) AND lease_token = ? AND published_at IS NULL")) {
            ps.setArray(1, idArray);
            ps.setObject(2, token);
            ps.executeUpdate();
        } finally {
            idArray.free();
        }
    }
}
