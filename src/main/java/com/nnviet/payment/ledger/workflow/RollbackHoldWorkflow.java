package com.nnviet.payment.ledger.workflow;

import com.nnviet.payment.common.Json;
import com.nnviet.payment.common.errors.HoldNotActiveException;
import com.nnviet.payment.ledger.Hold;
import com.nnviet.payment.ledger.HoldRepository;
import com.nnviet.payment.ledger.task.SettleHoldTask;
import com.nnviet.payment.outbox.OutboxWriter;
import com.nnviet.payment.wallet.WalletRepository;
import tools.jackson.databind.node.ObjectNode;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.UUID;

/**
 * Rolls back a hold: releases the reservation, no ledger entry. Works on an overdue hold too,
 * since it releases the money exactly like the sweeper would.
 */
public class RollbackHoldWorkflow {

    private final WalletRepository wallets;
    private final HoldRepository holds;
    private final SettleHoldTask settleHold;
    private final OutboxWriter outbox;

    public RollbackHoldWorkflow(WalletRepository wallets, HoldRepository holds,
                                SettleHoldTask settleHold, OutboxWriter outbox) {
        this.wallets = wallets;
        this.holds = holds;
        this.settleHold = settleHold;
        this.outbox = outbox;
    }

    public ObjectNode run(Connection conn, UUID holdId, String idemKey) throws SQLException {
        Hold hold = holds.findById(conn, holdId)
                .orElseThrow(() -> new HoldNotActiveException(holdId));
        wallets.lockById(conn, hold.walletId());
        boolean won = settleHold.settle(conn, hold, Hold.ROLLED_BACK,
                HoldRepository.ExpiryGuard.NONE);
        if (!won) {
            throw new HoldNotActiveException(holdId);
        }
        outbox.write(conn, "hold.rolled_back", Json.object()
                .put("holdId", holdId.toString())
                .put("walletId", hold.walletId().toString())
                .put("amount", hold.amount()));
        return Json.object()
                .put("holdId", holdId.toString())
                .put("status", Hold.ROLLED_BACK);
    }
}
