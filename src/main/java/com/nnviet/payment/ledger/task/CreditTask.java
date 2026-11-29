package com.nnviet.payment.ledger.task;

import com.nnviet.payment.common.Money;
import com.nnviet.payment.wallet.Wallet;
import com.nnviet.payment.wallet.WalletRepository;

import java.sql.Connection;
import java.sql.SQLException;

/**
 * balance += amount on a wallet the caller has locked in this transaction.
 * Every credit needs the overflow check, so it lives here rather than in a separate task.
 */
public class CreditTask {

    private final WalletRepository wallets;

    public CreditTask(WalletRepository wallets) {
        this.wallets = wallets;
    }

    /** Returns the new balance; rejects a result above Long.MAX_VALUE before writing. */
    public long credit(Connection conn, Wallet lockedWallet, long amount) throws SQLException {
        long balanceAfter = Money.add(lockedWallet.balance(), amount);
        wallets.applyDeltas(conn, lockedWallet.id(), amount, 0L);
        return balanceAfter;
    }
}
