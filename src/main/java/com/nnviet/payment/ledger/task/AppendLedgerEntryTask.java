package com.nnviet.payment.ledger.task;

import com.nnviet.payment.ledger.LedgerEntry;
import com.nnviet.payment.ledger.LedgerRepository;
import com.nnviet.payment.wallet.Wallet;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.UUID;

/**
 * Appends one ledger entry in the same transaction as the balance updates it records.
 */
public class AppendLedgerEntryTask {

    private final LedgerRepository ledger;

    public AppendLedgerEntryTask(LedgerRepository ledger) {
        this.ledger = ledger;
    }

    /** Wallets as returned by lockById in this transaction; null = the outside world. */
    public LedgerEntry append(Connection conn, String entryType, Wallet debitWallet,
                              Wallet creditWallet, long amount, UUID holdId,
                              String idempotencyKey) throws SQLException {
        return ledger.append(conn, entryType, debitWallet, creditWallet, amount,
                holdId, idempotencyKey);
    }
}
