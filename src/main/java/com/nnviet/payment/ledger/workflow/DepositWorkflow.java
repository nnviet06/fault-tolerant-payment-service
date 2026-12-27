package com.nnviet.payment.ledger.workflow;

import com.nnviet.payment.common.Json;
import com.nnviet.payment.common.Money;
import com.nnviet.payment.ledger.LedgerEntry;
import com.nnviet.payment.ledger.task.AppendLedgerEntryTask;
import com.nnviet.payment.outbox.OutboxWriter;
import com.nnviet.payment.wallet.Wallet;
import com.nnviet.payment.wallet.WalletRepository;
import tools.jackson.databind.node.ObjectNode;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.UUID;

/**
 * Deposit: money enters from outside (NULL debit side). Lock, append, outbox event.
 */
public class DepositWorkflow {

    private final WalletRepository wallets;
    private final AppendLedgerEntryTask appendEntry;
    private final OutboxWriter outbox;

    public DepositWorkflow(WalletRepository wallets, AppendLedgerEntryTask appendEntry,
                           OutboxWriter outbox) {
        this.wallets = wallets;
        this.appendEntry = appendEntry;
        this.outbox = outbox;
    }

    public ObjectNode run(Connection conn, UUID walletId, long amount, String idemKey)
            throws SQLException {
        Wallet wallet = wallets.lockById(conn, walletId);
        LedgerEntry entry = appendEntry.append(conn, LedgerEntry.DEPOSIT,
                null, wallet, amount, null, idemKey);
        outbox.write(conn, "deposit.recorded", entry.toJson());
        return Json.object()
                .set("entry", entry.toJson())
                .put("balanceAfter", Money.add(wallet.balance(), amount));
    }
}
