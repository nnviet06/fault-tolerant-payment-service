package com.nnviet.payment.ledger.workflow;

import com.nnviet.payment.common.Json;
import com.nnviet.payment.ledger.LedgerEntry;
import com.nnviet.payment.ledger.task.AppendLedgerEntryTask;
import com.nnviet.payment.ledger.task.ValidateBalanceTask;
import com.nnviet.payment.outbox.OutboxWriter;
import com.nnviet.payment.wallet.Wallet;
import com.nnviet.payment.wallet.WalletRepository;
import tools.jackson.databind.node.ObjectNode;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.UUID;

/**
 * Withdrawal: money leaves to outside (NULL credit side). Lock, check, append, outbox.
 * The row lock keeps check-then-debit race-free; the schema's balance >= 0 check backs it up.
 */
public class WithdrawWorkflow {

    private final WalletRepository wallets;
    private final ValidateBalanceTask validateBalance;
    private final AppendLedgerEntryTask appendEntry;
    private final OutboxWriter outbox;

    public WithdrawWorkflow(WalletRepository wallets, ValidateBalanceTask validateBalance,
                            AppendLedgerEntryTask appendEntry, OutboxWriter outbox) {
        this.wallets = wallets;
        this.validateBalance = validateBalance;
        this.appendEntry = appendEntry;
        this.outbox = outbox;
    }

    public ObjectNode run(Connection conn, UUID walletId, long amount, String idemKey)
            throws SQLException {
        Wallet wallet = wallets.lockById(conn, walletId);
        validateBalance.requireAvailable(wallet, amount);
        LedgerEntry entry = appendEntry.append(conn, LedgerEntry.WITHDRAWAL,
                wallet, null, amount, null, idemKey);
        outbox.write(conn, "withdrawal.recorded", entry.toJson());
        return Json.object()
                .set("entry", entry.toJson())
                .put("balanceAfter", wallet.balance() - amount);
    }
}
