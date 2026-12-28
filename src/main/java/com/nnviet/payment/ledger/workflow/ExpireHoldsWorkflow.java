package com.nnviet.payment.ledger.workflow;

import com.nnviet.payment.common.db.Tx;
import com.nnviet.payment.ledger.Hold;
import com.nnviet.payment.ledger.HoldRepository;
import com.nnviet.payment.ledger.task.SettleHoldTask;
import com.nnviet.payment.outbox.OutboxWriter;
import com.nnviet.payment.wallet.WalletRepository;
import io.vertx.core.json.JsonObject;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;
import java.util.UUID;

/**
 * Sweeper that expires overdue holds, one transaction per hold, so it never holds two wallet locks
 * and cannot deadlock with transfers. Losing the CAS to a commit is a no-op.
 */
public class ExpireHoldsWorkflow {

    private static final Logger log = LoggerFactory.getLogger(ExpireHoldsWorkflow.class);

    private final Tx tx;
    private final HoldRepository holds;
    private final WalletRepository wallets;
    private final SettleHoldTask settleHold;
    private final OutboxWriter outbox;
    private final int batchSize;

    public ExpireHoldsWorkflow(Tx tx, HoldRepository holds, WalletRepository wallets,
                               SettleHoldTask settleHold, OutboxWriter outbox,
                               int batchSize) {
        this.tx = tx;
        this.holds = holds;
        this.wallets = wallets;
        this.settleHold = settleHold;
        this.outbox = outbox;
        this.batchSize = batchSize;
    }

    /** One sweep; logs a failure instead of throwing, so the next tick tries again. */
    public void tick() {
        try {
            int expired = sweep();
            if (expired > 0) {
                log.info("expired {} hold(s)", expired);
            }
        } catch (Throwable failure) {
            log.warn("hold sweep failed, will retry: {}", failure.toString());
        }
    }

    int sweep() throws Exception {
        List<UUID> candidates = tx.inTx(conn -> holds.findExpiredActiveIds(conn, batchSize));
        int expired = 0;
        for (UUID holdId : candidates) {
            expired += tx.inTx(conn -> expireOne(conn, holdId));
        }
        return expired;
    }

    private int expireOne(Connection conn, UUID holdId) throws SQLException {
        Hold hold = holds.findById(conn, holdId).orElse(null);
        if (hold == null || !Hold.ACTIVE.equals(hold.status())) {
            return 0;
        }
        wallets.lockById(conn, hold.walletId());
        boolean won = settleHold.settle(conn, hold, Hold.EXPIRED,
                HoldRepository.ExpiryGuard.MUST_BE_EXPIRED);
        if (!won) {
            return 0; // a commit or rollback settled it first
        }
        outbox.write(conn, "hold.expired", new JsonObject()
                .put("holdId", hold.id().toString())
                .put("walletId", hold.walletId().toString())
                .put("amount", hold.amount()));
        return 1;
    }
}
