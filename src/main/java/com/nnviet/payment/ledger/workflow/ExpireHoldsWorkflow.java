package com.nnviet.payment.ledger.workflow;

import com.nnviet.payment.common.Json;
import com.nnviet.payment.common.db.Tx;
import com.nnviet.payment.ledger.Hold;
import com.nnviet.payment.ledger.HoldRepository;
import com.nnviet.payment.ledger.task.SettleHoldTask;
import com.nnviet.payment.outbox.OutboxWriter;
import com.nnviet.payment.wallet.WalletRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.UUID;

/**
 * Sweeper that expires overdue holds in batches, one transaction each, until none is left.
 * It locks the wallets of a batch in the same order as transfers, so the two cannot deadlock.
 */
public class ExpireHoldsWorkflow {

    private static final Logger log = LoggerFactory.getLogger(ExpireHoldsWorkflow.class);

    private static final int LOCK_WAIT_MS = 2_000;

    private final Tx tx;
    private final HoldRepository holds;
    private final WalletRepository wallets;
    private final SettleHoldTask settleHold;
    private final OutboxWriter outbox;
    private final int batchSize;
    private volatile boolean stopped;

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
            sweep();
        } catch (Throwable failure) {
            log.warn("hold sweep failed, will retry: {}", failure.toString());
        }
    }

    /** Ends the running sweep after its current batch, so a backlog cannot delay the shutdown. */
    public void stop() {
        stopped = true;
    }

    private void sweep() throws Exception {
        while (!stopped) {
            Batch batch = tx.inTx(this::expireBatch);
            if (batch.found() == 0) {
                return;
            }
            if (batch.expired() > 0) {
                log.info("expired {} hold(s)", batch.expired());
            }
        }
    }

    /** expired is lower than found when something else settled some of the holds first. */
    private record Batch(int found, int expired) {
    }

    private Batch expireBatch(Connection conn) throws SQLException {
        List<Hold> overdue = holds.findOverdue(conn, batchSize);
        if (overdue.isEmpty()) {
            return new Batch(0, 0);
        }
        // one stuck wallet must not keep the rest of the batch locked for good
        wallets.limitLockWait(conn, LOCK_WAIT_MS);
        // sorted here, not in SQL: Java and Postgres order UUIDs differently, and transfers use Java's
        Set<UUID> walletIds = new TreeSet<>();
        overdue.forEach(hold -> walletIds.add(hold.walletId()));
        for (UUID walletId : walletIds) {
            wallets.lockById(conn, walletId);
        }
        List<Hold> expired = settleHold.expire(conn, overdue.stream().map(Hold::id).toList());
        outbox.writeAll(conn, "hold.expired", expired.stream()
                .map(hold -> Json.object()
                        .put("holdId", hold.id().toString())
                        .put("walletId", hold.walletId().toString())
                        .put("amount", hold.amount()))
                .toList());
        return new Batch(overdue.size(), expired.size());
    }
}
