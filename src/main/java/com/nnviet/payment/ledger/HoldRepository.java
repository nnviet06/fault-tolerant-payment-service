package com.nnviet.payment.ledger;

import java.sql.Array;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

/**
 * Holds table access. Every expiry check uses the database clock, so app clock skew cannot split them.
 */
public class HoldRepository {

    /** Extra predicate for the compare-and-set transition. */
    public enum ExpiryGuard {
        /** No expiry condition (rollback releases the reservation either way). */
        NONE,
        /** Commit must not settle a hold that already passed its TTL. */
        MUST_NOT_BE_EXPIRED
    }

    private static final String COLUMNS = "id, wallet_id, amount, status, expires_at";

    public Hold insert(Connection conn, UUID id, UUID walletId, long amount, int ttlSeconds)
            throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(
                "INSERT INTO holds (id, wallet_id, amount, status, expires_at) "
                        + "VALUES (?, ?, ?, 'ACTIVE', now() + (? * interval '1 second')) "
                        + "RETURNING expires_at")) {
            ps.setObject(1, id);
            ps.setObject(2, walletId);
            ps.setLong(3, amount);
            ps.setInt(4, ttlSeconds);
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                return new Hold(id, walletId, amount, Hold.ACTIVE,
                        rs.getObject("expires_at", OffsetDateTime.class).toInstant());
            }
        }
    }

    public Optional<Hold> findById(Connection conn, UUID id) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(
                "SELECT " + COLUMNS + " FROM holds WHERE id = ?")) {
            ps.setObject(1, id);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? Optional.of(read(rs)) : Optional.empty();
            }
        }
    }

    /**
     * Compare-and-set out of ACTIVE, so every hold settles exactly once. False if another settle won.
     */
    public boolean transitionFromActive(Connection conn, UUID id, String toStatus,
                                        ExpiryGuard guard) throws SQLException {
        String sql = "UPDATE holds SET status = ?, settled_at = now() "
                + "WHERE id = ? AND status = 'ACTIVE'"
                + switch (guard) {
                    case NONE -> "";
                    case MUST_NOT_BE_EXPIRED -> " AND expires_at > now()";
                };
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, toStatus);
            ps.setObject(2, id);
            return ps.executeUpdate() == 1;
        }
    }

    /** Overdue holds not settled yet, grouped by wallet so a batch locks as few wallets as it can. */
    public List<Hold> findOverdue(Connection conn, int limit) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(
                "SELECT " + COLUMNS + " FROM holds "
                        + "WHERE status = 'ACTIVE' AND expires_at <= now() "
                        + "ORDER BY wallet_id, expires_at LIMIT ?")) {
            ps.setInt(1, limit);
            return readAll(ps);
        }
    }

    /**
     * The same compare-and-set for many holds: ACTIVE and overdue becomes EXPIRED. Returns only the
     * holds this call settled; one that something else settled first is left out.
     */
    public List<Hold> expire(Connection conn, List<UUID> ids) throws SQLException {
        Array idArray = conn.createArrayOf("uuid", ids.toArray());
        try (PreparedStatement ps = conn.prepareStatement(
                "UPDATE holds SET status = 'EXPIRED', settled_at = now() "
                        + "WHERE id = ANY(?) AND status = 'ACTIVE' AND expires_at <= now() "
                        + "RETURNING " + COLUMNS)) {
            ps.setArray(1, idArray);
            return readAll(ps);
        } finally {
            idArray.free();
        }
    }

    private static List<Hold> readAll(PreparedStatement ps) throws SQLException {
        try (ResultSet rs = ps.executeQuery()) {
            List<Hold> holds = new ArrayList<>();
            while (rs.next()) {
                holds.add(read(rs));
            }
            return holds;
        }
    }

    private static Hold read(ResultSet rs) throws SQLException {
        return new Hold(
                rs.getObject("id", UUID.class),
                rs.getObject("wallet_id", UUID.class),
                rs.getLong("amount"),
                rs.getString("status"),
                rs.getObject("expires_at", OffsetDateTime.class).toInstant());
    }
}
