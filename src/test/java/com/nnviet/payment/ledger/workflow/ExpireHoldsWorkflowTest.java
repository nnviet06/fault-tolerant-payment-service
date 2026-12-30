package com.nnviet.payment.ledger.workflow;

import com.nnviet.payment.common.db.Tx;
import com.nnviet.payment.ledger.HoldRepository;
import com.nnviet.payment.ledger.task.SettleHoldTask;
import com.nnviet.payment.outbox.OutboxWriter;
import com.nnviet.payment.testsupport.TestDb;
import com.nnviet.payment.wallet.WalletRepository;
import com.zaxxer.hikari.HikariDataSource;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;

import java.sql.Connection;
import java.sql.Statement;

import static org.junit.jupiter.api.Assertions.assertEquals;

class ExpireHoldsWorkflowTest {

    @Test
    void theNextTickSweepsAfterOneGotNoConnection() throws Exception {
        Assumptions.assumeTrue(TestDb.available(), TestDb.SKIP_MESSAGE);
        TestDb.ensureSchema();
        TestDb.truncateAll();
        insertExpiredHold();
        try (HikariDataSource dataSource = TestDb.pool(1)) {
            WalletRepository wallets = new WalletRepository();
            HoldRepository holds = new HoldRepository();
            ExpireHoldsWorkflow sweeper = new ExpireHoldsWorkflow(new Tx(dataSource), holds,
                    wallets, new SettleHoldTask(wallets, holds), new OutboxWriter(), 10);

            try (Connection ignored = dataSource.getConnection()) {
                sweeper.tick();
                assertEquals(1, count("holds WHERE status = 'ACTIVE'"),
                        "the only connection was taken");
            }

            sweeper.tick();

            assertEquals(1, count("holds WHERE status = 'EXPIRED'"));
            assertEquals(1, count("wallets WHERE held_amount = 0 AND balance = 100"));
            assertEquals(1, count("outbox WHERE event_type = 'hold.expired'"));
        }
    }

    @Test
    void oneTickClearsABacklogLargerThanABatch() throws Exception {
        Assumptions.assumeTrue(TestDb.available(), TestDb.SKIP_MESSAGE);
        TestDb.ensureSchema();
        TestDb.truncateAll();
        for (int i = 0; i < 25; i++) {
            insertExpiredHold();
        }
        try (HikariDataSource dataSource = TestDb.pool(1)) {
            WalletRepository wallets = new WalletRepository();
            HoldRepository holds = new HoldRepository();

            new ExpireHoldsWorkflow(new Tx(dataSource), holds, wallets,
                    new SettleHoldTask(wallets, holds), new OutboxWriter(), 10).tick();

            assertEquals(0, count("holds WHERE status = 'ACTIVE'"));
            assertEquals(25, count("wallets WHERE held_amount = 0 AND balance = 100"));
            assertEquals(25, count("outbox WHERE event_type = 'hold.expired'"));
        }
    }

    private static void insertExpiredHold() throws Exception {
        try (Connection conn = TestDb.open(); Statement stmt = conn.createStatement()) {
            stmt.execute("WITH w AS (INSERT INTO wallets (id, owner_name, balance, held_amount) "
                    + "VALUES (gen_random_uuid(), 'sweep-test', 100, 40) RETURNING id) "
                    + "INSERT INTO holds (id, wallet_id, amount, status, expires_at) "
                    + "SELECT gen_random_uuid(), id, 40, 'ACTIVE', now() - interval '1 minute' FROM w");
        }
    }

    private static long count(String fromWhere) {
        return TestDb.queryLong("SELECT count(*) FROM " + fromWhere);
    }
}
