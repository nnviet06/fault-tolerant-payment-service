package com.nnviet.payment.ledger.task;

import com.nnviet.payment.ledger.Hold;
import com.nnviet.payment.ledger.HoldRepository;
import com.nnviet.payment.wallet.WalletRepository;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * Moves holds out of ACTIVE and releases the reservation of those this call settled, no others.
 */
public class SettleHoldTask {

    private final WalletRepository wallets;
    private final HoldRepository holds;

    public SettleHoldTask(WalletRepository wallets, HoldRepository holds) {
        this.wallets = wallets;
        this.holds = holds;
    }

    /** False if another settle won first; the caller decides if that is an error. */
    public boolean settle(Connection conn, Hold hold, String toStatus,
                          HoldRepository.ExpiryGuard guard) throws SQLException {
        boolean won = holds.transitionFromActive(conn, hold.id(), toStatus, guard);
        if (won) {
            wallets.applyDeltas(conn, hold.walletId(), 0L, -hold.amount());
        }
        return won;
    }

    /**
     * Expires overdue holds whose wallets the caller locked. Money is released only for the holds
     * returned: one may have been settled between the lookup and the lock.
     */
    public List<Hold> expire(Connection conn, List<UUID> holdIds) throws SQLException {
        List<Hold> expired = holds.expire(conn, holdIds);
        Map<UUID, Long> heldByWallet = new HashMap<>();
        for (Hold hold : expired) {
            heldByWallet.merge(hold.walletId(), hold.amount(), Math::addExact);
        }
        wallets.releaseHeld(conn, heldByWallet);
        return expired;
    }
}
