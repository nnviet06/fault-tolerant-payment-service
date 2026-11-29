package com.nnviet.payment.ledger.workflow;

import com.nnviet.payment.common.errors.ValidationException;
import com.nnviet.payment.ledger.Hold;
import com.nnviet.payment.ledger.HoldRepository;
import com.nnviet.payment.ledger.LedgerRepository;
import com.nnviet.payment.ledger.task.AcquireHoldTask;
import com.nnviet.payment.ledger.task.AppendLedgerEntryTask;
import com.nnviet.payment.ledger.task.CreditTask;
import com.nnviet.payment.ledger.task.DebitTask;
import com.nnviet.payment.ledger.task.SettleHoldTask;
import com.nnviet.payment.ledger.task.ValidateBalanceTask;
import com.nnviet.payment.outbox.OutboxWriter;
import com.nnviet.payment.testsupport.TestDb;
import com.nnviet.payment.wallet.Wallet;
import com.nnviet.payment.wallet.WalletRepository;
import io.vertx.core.json.JsonObject;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * A credit that would push a balance past Long.MAX_VALUE must be a 400 ValidationException
 * that writes nothing, on every path that credits: deposit, transfer, hold commit.
 */
class CreditOverflowTest {

    private static final long NEAR_MAX = Long.MAX_VALUE - 5;

    private final WalletRepository wallets = new WalletRepository();
    private final HoldRepository holds = new HoldRepository();
    private final ValidateBalanceTask validateBalance = new ValidateBalanceTask();
    private final DebitTask debit = new DebitTask(wallets);
    private final CreditTask credit = new CreditTask(wallets);
    private final AppendLedgerEntryTask appendEntry =
            new AppendLedgerEntryTask(new LedgerRepository());
    private final OutboxWriter outbox = new OutboxWriter();

    private final DepositWorkflow deposit =
            new DepositWorkflow(wallets, credit, appendEntry, outbox);
    private final TransferWorkflow transfer =
            new TransferWorkflow(wallets, validateBalance, debit, credit, appendEntry, outbox);
    private final HoldWorkflow hold = new HoldWorkflow(
            wallets, validateBalance, new AcquireHoldTask(wallets, holds), outbox);
    private final CommitHoldWorkflow commitHold = new CommitHoldWorkflow(
            wallets, holds, new SettleHoldTask(wallets, holds), debit, credit, appendEntry, outbox);

    @BeforeAll
    static void requireDb() throws Exception {
        Assumptions.assumeTrue(TestDb.available(), TestDb.SKIP_MESSAGE);
        TestDb.ensureSchema();
    }

    @BeforeEach
    void clean() throws Exception {
        TestDb.truncateAll();
    }

    @Test
    void depositPastMaxIsRejectedAndWritesNothing() throws Exception {
        UUID target = UUID.randomUUID();
        try (Connection conn = TestDb.open()) {
            conn.setAutoCommit(false);
            wallets.insert(conn, new Wallet(target, "target", NEAR_MAX, 0));
            conn.commit();
            long outboxBefore = count(conn, "outbox");

            assertThrows(ValidationException.class,
                    () -> deposit.run(conn, target, 10, "dep-overflow"));
            conn.rollback();

            assertEquals(NEAR_MAX, wallets.lockById(conn, target).balance());
            assertEquals(0, count(conn, "ledger_entries"));
            assertEquals(outboxBefore, count(conn, "outbox"));
            conn.commit();
        }
    }

    @Test
    void depositUpToExactlyMaxSucceeds() throws Exception {
        UUID target = UUID.randomUUID();
        try (Connection conn = TestDb.open()) {
            conn.setAutoCommit(false);
            wallets.insert(conn, new Wallet(target, "target", NEAR_MAX, 0));
            conn.commit();

            JsonObject result = deposit.run(conn, target, 5, "dep-to-max");
            conn.commit();

            assertEquals(Long.MAX_VALUE, result.getLong("balanceAfter"));
            assertEquals(Long.MAX_VALUE, wallets.lockById(conn, target).balance());
            assertEquals(1, count(conn, "ledger_entries"));
            conn.commit();
        }
    }

    @Test
    void transferPastMaxIsRejectedAndWritesNothing() throws Exception {
        UUID source = UUID.randomUUID();
        UUID target = UUID.randomUUID();
        try (Connection conn = TestDb.open()) {
            conn.setAutoCommit(false);
            wallets.insert(conn, new Wallet(source, "source", 100, 0));
            wallets.insert(conn, new Wallet(target, "target", NEAR_MAX, 0));
            conn.commit();
            long outboxBefore = count(conn, "outbox");

            assertThrows(ValidationException.class,
                    () -> transfer.run(conn, source, target, 10, "xfer-overflow"));
            conn.rollback();

            assertEquals(100, wallets.lockById(conn, source).balance(),
                    "the debit before the failed credit must roll back too");
            assertEquals(NEAR_MAX, wallets.lockById(conn, target).balance());
            assertEquals(0, count(conn, "ledger_entries"));
            assertEquals(outboxBefore, count(conn, "outbox"));
            conn.commit();
        }
    }

    @Test
    void holdCommitPastMaxIsRejectedAndLeavesTheHoldActive() throws Exception {
        UUID source = UUID.randomUUID();
        UUID target = UUID.randomUUID();
        try (Connection conn = TestDb.open()) {
            conn.setAutoCommit(false);
            wallets.insert(conn, new Wallet(source, "source", 100, 0));
            wallets.insert(conn, new Wallet(target, "target", NEAR_MAX, 0));
            UUID holdId = UUID.fromString(hold.run(conn, source, 10, 60, "hold-create")
                    .getJsonObject("hold").getString("id"));
            conn.commit();
            long outboxBefore = count(conn, "outbox");

            assertThrows(ValidationException.class,
                    () -> commitHold.run(conn, holdId, target, "hold-commit-overflow"));
            conn.rollback();

            Wallet sourceAfter = wallets.lockById(conn, source);
            assertEquals(100, sourceAfter.balance());
            assertEquals(10, sourceAfter.heldAmount(), "the reservation must still be held");
            assertEquals(NEAR_MAX, wallets.lockById(conn, target).balance());
            assertEquals(Hold.ACTIVE, holds.findById(conn, holdId).orElseThrow().status(),
                    "the status CAS must roll back with the failed credit");
            assertEquals(0, count(conn, "ledger_entries"));
            assertEquals(outboxBefore, count(conn, "outbox"));
            conn.commit();
        }
    }

    private static long count(Connection conn, String table) throws SQLException {
        try (Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery("SELECT count(*) FROM " + table)) {
            rs.next();
            return rs.getLong(1);
        }
    }
}
