package com.nnviet.payment.ledger;

import com.nnviet.payment.common.Hashes;
import com.nnviet.payment.common.Json;
import com.nnviet.payment.common.Money;
import com.nnviet.payment.wallet.ChainHead;
import com.nnviet.payment.wallet.Wallet;
import tools.jackson.databind.node.ObjectNode;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Types;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * Append-only ledger; a movement's row and its balance changes are written here, from one amount.
 * Each wallet has its own hash chain, grown only under its row lock, so wallets append in parallel.
 */
public class LedgerRepository {

    public static final String GENESIS_HASH = "0".repeat(64);

    private static final String COLUMNS =
            "seq, entry_type, debit_wallet_id, debit_wallet_seq, debit_prev_hash, "
                    + "credit_wallet_id, credit_wallet_seq, credit_prev_hash, amount, hold_id, "
                    + "idempotency_key, created_at_ms, entry_hash";

    /**
     * Records one movement: the ledger row, then per wallet one UPDATE of balance and chain head.
     * The wallets must be locked in this transaction (heads come from that read); null = outside.
     * A credit that would pass Long.MAX_VALUE is rejected before anything is written.
     */
    public LedgerEntry append(Connection conn, String entryType, Wallet debitWallet,
                              Wallet creditWallet, long amount, UUID holdId,
                              String idempotencyKey) throws SQLException {
        UUID debitWalletId = debitWallet == null ? null : debitWallet.id();
        UUID creditWalletId = creditWallet == null ? null : creditWallet.id();
        if (debitWalletId != null && debitWalletId.equals(creditWalletId)) {
            // workflows reject this earlier; the schema CHECK backs it up
            throw new IllegalStateException("a ledger entry cannot debit and credit the same wallet");
        }
        ChainHead debit = headOf(debitWallet);
        ChainHead credit = headOf(creditWallet);
        if (creditWallet != null) {
            Money.add(creditWallet.balance(), amount); // throws ValidationException (400)
        }
        Long debitSeq = debit == null ? null : debit.seq() + 1;
        String debitPrev = debit == null ? null : debit.hash();
        Long creditSeq = credit == null ? null : credit.seq() + 1;
        String creditPrev = credit == null ? null : credit.hash();
        long createdAtMs = System.currentTimeMillis();
        String entryHash = Hashes.sha256Hex(canonical(entryType,
                debitWalletId, debitSeq, debitPrev, creditWalletId, creditSeq, creditPrev,
                amount, holdId, idempotencyKey, createdAtMs));

        long seq = insert(conn, entryType, debitWalletId, debitSeq, debitPrev,
                creditWalletId, creditSeq, creditPrev, amount, holdId, idempotencyKey,
                createdAtMs, entryHash);

        // same id order as the workflows' lock order
        if (debit != null && credit != null && creditWalletId.compareTo(debitWalletId) < 0) {
            moveAndAdvance(conn, creditWalletId, amount, credit.seq(), creditSeq, entryHash);
            moveAndAdvance(conn, debitWalletId, -amount, debit.seq(), debitSeq, entryHash);
        } else {
            if (debit != null) {
                moveAndAdvance(conn, debitWalletId, -amount, debit.seq(), debitSeq, entryHash);
            }
            if (credit != null) {
                moveAndAdvance(conn, creditWalletId, amount, credit.seq(), creditSeq, entryHash);
            }
        }
        return new LedgerEntry(seq, entryType, debitWalletId, debitSeq, debitPrev,
                creditWalletId, creditSeq, creditPrev, amount, holdId, idempotencyKey,
                createdAtMs, entryHash);
    }

    public List<LedgerEntry> listByWallet(Connection conn, UUID walletId, int limit)
            throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(
                "SELECT " + COLUMNS + " FROM ledger_entries "
                        + "WHERE debit_wallet_id = ? OR credit_wallet_id = ? "
                        + "ORDER BY seq DESC LIMIT ?")) {
            ps.setObject(1, walletId);
            ps.setObject(2, walletId);
            ps.setInt(3, limit);
            return readAll(ps);
        }
    }

    public List<LedgerEntry> listRecent(Connection conn, int limit) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(
                "SELECT " + COLUMNS + " FROM ledger_entries ORDER BY seq DESC LIMIT ?")) {
            ps.setInt(1, limit);
            return readAll(ps);
        }
    }

    /**
     * Checks every wallet chain: no position gaps, prev hashes link, hashes recompute, head matches.
     * Must be the first statement of its transaction, so concurrent appends cannot cause false alarms.
     */
    public ChainVerification verifyChain(Connection conn) throws SQLException {
        try (Statement stmt = conn.createStatement()) {
            stmt.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ");
        }
        Map<UUID, ChainHead> wallets = new LinkedHashMap<>();
        try (PreparedStatement ps = conn.prepareStatement(
                "SELECT id, chain_seq, chain_head FROM wallets ORDER BY id");
             ResultSet rs = ps.executeQuery()) {
            while (rs.next()) {
                wallets.put(rs.getObject("id", UUID.class),
                        new ChainHead(rs.getLong("chain_seq"), rs.getString("chain_head")));
            }
        }
        long checkedRows = 0;
        for (Map.Entry<UUID, ChainHead> wallet : wallets.entrySet()) {
            UUID walletId = wallet.getKey();
            long expectedPosition = 1;
            String expectedPrev = GENESIS_HASH;
            for (Link link : readChain(conn, walletId)) {
                LedgerEntry e = link.entry();
                if (link.position() != expectedPosition) {
                    return ChainVerification.broken(checkedRows, wallets.size(), e.seq(), walletId,
                            "wallet chain position gap: expected " + expectedPosition
                                    + ", found " + link.position());
                }
                if (!link.prevHash().equals(expectedPrev)) {
                    return ChainVerification.broken(checkedRows, wallets.size(), e.seq(), walletId,
                            "prev hash does not match the wallet's previous link");
                }
                String recomputed = Hashes.sha256Hex(canonical(e.entryType(),
                        e.debitWalletId(), e.debitWalletSeq(), e.debitPrevHash(),
                        e.creditWalletId(), e.creditWalletSeq(), e.creditPrevHash(),
                        e.amount(), e.holdId(), e.idempotencyKey(), e.createdAtMs()));
                if (!recomputed.equals(e.entryHash())) {
                    return ChainVerification.broken(checkedRows, wallets.size(), e.seq(), walletId,
                            "entry hash mismatch: stored content was altered");
                }
                // a transfer row is walked once per side; count it once
                if (link.debitSide() || e.debitWalletId() == null) {
                    checkedRows++;
                }
                expectedPosition++;
                expectedPrev = e.entryHash();
            }
            ChainHead head = wallet.getValue();
            long lastPosition = expectedPosition - 1;
            if (head.seq() != lastPosition || !head.hash().equals(expectedPrev)) {
                return ChainVerification.broken(checkedRows, wallets.size(), null, walletId,
                        "wallet chain head (position " + head.seq()
                                + ") does not match its last ledger link (position " + lastPosition
                                + "): links missing or head altered");
            }
        }
        return ChainVerification.ok(checkedRows, wallets.size());
    }

    public record ChainVerification(boolean valid, long checkedCount, long walletsChecked,
                                    Long firstBrokenSeq, UUID walletId, String reason) {

        static ChainVerification ok(long checkedCount, long walletsChecked) {
            return new ChainVerification(true, checkedCount, walletsChecked, null, null, null);
        }

        static ChainVerification broken(long checkedCount, long walletsChecked, Long brokenSeq,
                                        UUID walletId, String reason) {
            return new ChainVerification(false, checkedCount, walletsChecked, brokenSeq,
                    walletId, reason);
        }

        public ObjectNode toJson() {
            ObjectNode json = Json.object()
                    .put("valid", valid)
                    .put("checkedCount", checkedCount)
                    .put("walletsChecked", walletsChecked);
            if (firstBrokenSeq != null) {
                json.put("firstBrokenSeq", firstBrokenSeq);
            }
            if (walletId != null) {
                json.put("walletId", walletId.toString());
            }
            if (reason != null) {
                json.put("reason", reason);
            }
            return json;
        }
    }

    /** One row seen as a link of one wallet's chain. */
    private record Link(LedgerEntry entry, boolean debitSide, long position, String prevHash) {
    }

    private static List<Link> readChain(Connection conn, UUID walletId) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(
                "SELECT " + COLUMNS + ", true AS link_debit, debit_wallet_seq AS link_position, "
                        + "debit_prev_hash AS link_prev FROM ledger_entries WHERE debit_wallet_id = ? "
                        + "UNION ALL "
                        + "SELECT " + COLUMNS + ", false, credit_wallet_seq, credit_prev_hash "
                        + "FROM ledger_entries WHERE credit_wallet_id = ? "
                        + "ORDER BY link_position")) {
            ps.setObject(1, walletId);
            ps.setObject(2, walletId);
            try (ResultSet rs = ps.executeQuery()) {
                List<Link> links = new ArrayList<>();
                while (rs.next()) {
                    links.add(new Link(read(rs), rs.getBoolean("link_debit"),
                            rs.getLong("link_position"), rs.getString("link_prev")));
                }
                return links;
            }
        }
    }

    /** Chain head of one side; null for the outside world. */
    private static ChainHead headOf(Wallet wallet) {
        if (wallet == null) {
            return null;
        }
        if (wallet.head() == null) {
            throw new IllegalStateException("wallet " + wallet.id()
                    + " has no chain head: pass the wallet read by lockById");
        }
        return wallet.head();
    }

    /**
     * Balance change + compare-and-set of the chain head in one statement; a moved head fails the
     * transaction instead of forking the chain. The CAS, not the one-sided unique indexes, stops
     * two links taking the same position. Schema CHECKs still refuse a negative balance.
     */
    private static void moveAndAdvance(Connection conn, UUID walletId, long balanceDelta,
                                       long expectedSeq, long newSeq, String newHash)
            throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(
                "UPDATE wallets SET balance = balance + ?, chain_seq = ?, chain_head = ? "
                        + "WHERE id = ? AND chain_seq = ?")) {
            ps.setLong(1, balanceDelta);
            ps.setLong(2, newSeq);
            ps.setString(3, newHash);
            ps.setObject(4, walletId);
            ps.setLong(5, expectedSeq);
            if (ps.executeUpdate() != 1) {
                throw new IllegalStateException("chain head of wallet " + walletId
                        + " moved during this append: the caller must hold the wallet row lock");
            }
        }
    }

    private static long insert(Connection conn, String entryType,
                               UUID debitWalletId, Long debitSeq, String debitPrev,
                               UUID creditWalletId, Long creditSeq, String creditPrev,
                               long amount, UUID holdId, String idempotencyKey,
                               long createdAtMs, String entryHash) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(
                "INSERT INTO ledger_entries (entry_type, debit_wallet_id, debit_wallet_seq, "
                        + "debit_prev_hash, credit_wallet_id, credit_wallet_seq, credit_prev_hash, "
                        + "amount, hold_id, idempotency_key, created_at_ms, entry_hash) "
                        + "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) RETURNING seq")) {
            ps.setString(1, entryType);
            ps.setObject(2, debitWalletId);
            setNullableLong(ps, 3, debitSeq);
            ps.setString(4, debitPrev);
            ps.setObject(5, creditWalletId);
            setNullableLong(ps, 6, creditSeq);
            ps.setString(7, creditPrev);
            ps.setLong(8, amount);
            ps.setObject(9, holdId);
            ps.setString(10, idempotencyKey);
            ps.setLong(11, createdAtMs);
            ps.setString(12, entryHash);
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                return rs.getLong(1);
            }
        }
    }

    private static void setNullableLong(PreparedStatement ps, int index, Long value)
            throws SQLException {
        if (value == null) {
            ps.setNull(index, Types.BIGINT);
        } else {
            ps.setLong(index, value);
        }
    }

    /**
     * Hash input built only from stored, unchanging columns, so verify can rebuild it from the DB.
     * seq (the row id) is left out on purpose: the proof is each wallet's position and prev hash.
     */
    private static String canonical(String entryType,
                                    UUID debit, Long debitSeq, String debitPrev,
                                    UUID credit, Long creditSeq, String creditPrev,
                                    long amount, UUID holdId, String idempotencyKey,
                                    long createdAtMs) {
        return entryType
                + "|" + orDash(debit) + "|" + orDash(debitSeq) + "|" + orDash(debitPrev)
                + "|" + orDash(credit) + "|" + orDash(creditSeq) + "|" + orDash(creditPrev)
                + "|" + amount
                + "|" + orDash(holdId)
                + "|" + orDash(idempotencyKey)
                + "|" + createdAtMs;
    }

    private static String orDash(Object value) {
        return value == null ? "-" : value.toString();
    }

    private static List<LedgerEntry> readAll(PreparedStatement ps) throws SQLException {
        try (ResultSet rs = ps.executeQuery()) {
            List<LedgerEntry> entries = new ArrayList<>();
            while (rs.next()) {
                entries.add(read(rs));
            }
            return entries;
        }
    }

    private static LedgerEntry read(ResultSet rs) throws SQLException {
        return new LedgerEntry(
                rs.getLong("seq"),
                rs.getString("entry_type"),
                rs.getObject("debit_wallet_id", UUID.class),
                rs.getObject("debit_wallet_seq", Long.class),
                rs.getString("debit_prev_hash"),
                rs.getObject("credit_wallet_id", UUID.class),
                rs.getObject("credit_wallet_seq", Long.class),
                rs.getString("credit_prev_hash"),
                rs.getLong("amount"),
                rs.getObject("hold_id", UUID.class),
                rs.getString("idempotency_key"),
                rs.getLong("created_at_ms"),
                rs.getString("entry_hash"));
    }
}
