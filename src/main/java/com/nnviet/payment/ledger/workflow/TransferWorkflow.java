package com.nnviet.payment.ledger.workflow;

import com.nnviet.payment.common.Json;
import com.nnviet.payment.common.bench.PhaseTimings;
import com.nnviet.payment.common.bench.PhaseTimings.Mark;
import com.nnviet.payment.common.errors.ValidationException;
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
 * Moves money between two wallets in one transaction.
 * Wallets are locked in id order, so A->B and B->A queue instead of deadlocking.
 */
public class TransferWorkflow {

    private final WalletRepository wallets;
    private final ValidateBalanceTask validateBalance;
    private final AppendLedgerEntryTask appendEntry;
    private final OutboxWriter outbox;

    public TransferWorkflow(WalletRepository wallets, ValidateBalanceTask validateBalance,
                            AppendLedgerEntryTask appendEntry, OutboxWriter outbox) {
        this.wallets = wallets;
        this.validateBalance = validateBalance;
        this.appendEntry = appendEntry;
        this.outbox = outbox;
    }

    public ObjectNode run(Connection conn, UUID fromWalletId, UUID toWalletId, long amount,
                          String idemKey) throws SQLException {
        if (fromWalletId.equals(toWalletId)) {
            throw new ValidationException("cannot transfer to the same wallet");
        }
        Wallet from;
        Wallet to;
        PhaseTimings.global().mark(Mark.ROW_START); // no-op unless BENCH_TIMING=true
        if (fromWalletId.compareTo(toWalletId) < 0) {
            from = wallets.lockById(conn, fromWalletId);
            to = wallets.lockById(conn, toWalletId);
        } else {
            to = wallets.lockById(conn, toWalletId);
            from = wallets.lockById(conn, fromWalletId);
        }
        PhaseTimings.global().mark(Mark.ROW_END);
        validateBalance.requireAvailable(from, amount);
        LedgerEntry entry = appendEntry.append(conn, LedgerEntry.TRANSFER,
                from, to, amount, null, idemKey);
        outbox.write(conn, "transfer.recorded", entry.toJson());
        return Json.object().set("entry", entry.toJson());
    }
}
