package com.nnviet.payment.ledger.workflow;

import com.nnviet.payment.common.db.Tx;
import com.nnviet.payment.ledger.HoldRepository;
import com.nnviet.payment.ledger.task.SettleHoldTask;
import com.nnviet.payment.outbox.OutboxWriter;
import com.nnviet.payment.testsupport.TestDb;
import com.nnviet.payment.wallet.Wallet;
import com.nnviet.payment.wallet.WalletRepository;
import com.zaxxer.hikari.HikariDataSource;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** What one sweep settles per transaction, and how it meets rollbacks, transfers and a shutdown. */
class ExpireHoldsBatchTest {

    private static final int BATCH = 10;

    private final WalletRepository wallets = new WalletRepository();
    private final HoldRepository holds = new HoldRepository();
    private final SettleHoldTask settleHold = new SettleHoldTask(wallets, holds);
    private final OutboxWriter outbox = new OutboxWriter();

    private HikariDataSource dataSource;
    private ExpireHoldsWorkflow sweeper;

    @BeforeAll
    static void requireDb() throws Exception {
        Assumptions.assumeTrue(TestDb.available(), TestDb.SKIP_MESSAGE);
        TestDb.ensureSchema();
    }

    @BeforeEach
    void setUp() throws Exception {
        TestDb.truncateAll();
        dataSource = TestDb.pool(1);
        sweeper = new ExpireHoldsWorkflow(
                new Tx(dataSource), holds, wallets, settleHold, outbox, BATCH);
    }

    @AfterEach
    void tearDown() {
        dataSource.close();
    }

    @Test
    void holdsOfOneWalletShareATransaction() throws Exception {
        // created in turns, so ordering by expiry alone would mix the wallets
        UUID[] owners = {wallet(UUID.randomUUID()), wallet(UUID.randomUUID()), wallet(UUID.randomUUID())};
        for (int i = 0; i < 3 * BATCH; i++) {
            hold(owners[i % 3], 1, -60 + i);
        }

        sweeper.tick();

        // settled_at is the start of the transaction
        assertEquals(3, TestDb.queryLong("SELECT count(DISTINCT settled_at) FROM holds"));
        assertEquals(3, TestDb.queryLong(
                "SELECT count(*) FROM (SELECT DISTINCT settled_at, wallet_id FROM holds) t"));
        assertEquals(0, held(owners[0]) + held(owners[1]) + held(owners[2]));
    }

    @Test
    void oneBatchCoversManyWalletsAndWritesOneEventPerHold() throws Exception {
        for (int i = 0; i < BATCH; i++) {
            hold(wallet(UUID.randomUUID()), 1 + i, -60);
        }

        sweeper.tick();

        assertEquals(1, TestDb.queryLong("SELECT count(DISTINCT settled_at) FROM holds"));
        assertEquals(0, TestDb.queryLong("SELECT sum(held_amount) FROM wallets"));
        assertEquals(BATCH, count("outbox"));
        assertEquals(BATCH, TestDb.queryLong("SELECT count(*) FROM holds h JOIN outbox o "
                + "ON o.event_type = 'hold.expired' AND o.payload->>'holdId' = h.id::text "
                + "AND o.payload->>'walletId' = h.wallet_id::text "
                + "AND (o.payload->>'amount')::bigint = h.amount"));
    }

    @Test
    void aHoldThatIsNotOverdueStays() throws Exception {
        UUID owner = wallet(UUID.randomUUID());
        hold(owner, 5, -60);
        UUID valid = hold(owner, 7, 3600);

        sweeper.tick();

        assertEquals("ACTIVE", status(valid));
        assertEquals(7, held(owner));
        assertEquals(1, count("outbox"));
    }

    @Test
    void aRollbackBetweenLookupAndLockIsNotReleasedTwice() throws Exception {
        UUID owner = wallet(UUID.randomUUID());
        UUID rolledBack = hold(owner, 5, -60);
        UUID overdue = hold(owner, 6, -60);
        hold(owner, 20, 3600); // keeps held_amount high enough for a double release to pass the CHECK
        try (Connection client = TestDb.open()) {
            client.setAutoCommit(false);
            new RollbackHoldWorkflow(wallets, holds, settleHold, outbox).run(client, rolledBack, "rb");

            // not committed yet: the sweep still finds the hold, then waits for the wallet
            CompletableFuture<Void> sweep = CompletableFuture.runAsync(sweeper::tick);
            awaitBlocked();
            client.commit();
            sweep.get(10, TimeUnit.SECONDS);
        }

        assertEquals("ROLLED_BACK", status(rolledBack));
        assertEquals("EXPIRED", status(overdue));
        assertEquals(20, held(owner));
        assertEquals(2, count("outbox"));
        assertEquals(1, count("outbox WHERE event_type = 'hold.expired' "
                + "AND payload->>'holdId' = '" + overdue + "'"));
    }

    @Test
    void aBatchLostToRollbacksDoesNotEndTheSweep() throws Exception {
        // the lower id comes first in the sweep, so its holds fill the first batch
        UUID first = wallet(UUID.fromString("00000000-0000-4000-8000-000000000001"));
        UUID second = wallet(UUID.fromString("00000000-0000-4000-8000-000000000002"));
        List<UUID> lost = new ArrayList<>();
        for (int i = 0; i < BATCH; i++) {
            lost.add(hold(first, 1, -60));
            hold(second, 1, -60);
        }
        try (Connection client = TestDb.open()) {
            client.setAutoCommit(false);
            RollbackHoldWorkflow rollback =
                    new RollbackHoldWorkflow(wallets, holds, settleHold, outbox);
            for (UUID holdId : lost) {
                rollback.run(client, holdId, "rb-" + holdId);
            }

            CompletableFuture<Void> sweep = CompletableFuture.runAsync(sweeper::tick);
            awaitBlocked();
            client.commit();
            sweep.get(10, TimeUnit.SECONDS);
        }

        assertEquals(BATCH, count("holds WHERE status = 'ROLLED_BACK'"));
        assertEquals(BATCH, count("holds WHERE status = 'EXPIRED'"));
        assertEquals(0, held(first) + held(second));
    }

    @Test
    void aStuckWalletDoesNotKeepTheOthersLocked() throws Exception {
        UUID stuck = UUID.fromString("00000000-0000-4000-8000-000000000001");
        UUID free = UUID.fromString("ffffffff-0000-4000-8000-000000000001");
        assertTrue(free.compareTo(stuck) < 0, "the sweep locks this one before it gets stuck");
        hold(wallet(stuck), 1, -60);
        hold(wallet(free), 1, -60);
        try (Connection other = TestDb.open()) {
            other.setAutoCommit(false);
            wallets.lockById(other, stuck);

            CompletableFuture.runAsync(sweeper::tick).get(30, TimeUnit.SECONDS); // gives up
            wallets.lockById(other, free);
            assertEquals(2, count("holds WHERE status = 'ACTIVE'"));
        }

        sweeper.tick();

        assertEquals(2, count("holds WHERE status = 'EXPIRED'"));
    }

    @Test
    void walletsAreLockedInTheSameOrderAsTransfers() throws Exception {
        UUID low = UUID.fromString("00000000-0000-4000-8000-000000000001");
        UUID high = UUID.fromString("ffffffff-0000-4000-8000-000000000001");
        assertTrue(high.compareTo(low) < 0, "Java puts it first, Postgres puts it last");
        hold(wallet(low), 1, -60);
        hold(wallet(high), 1, -60);
        try (Connection transfer = TestDb.open()) {
            transfer.setAutoCommit(false);
            wallets.lockById(transfer, high);

            CompletableFuture<Void> sweep = CompletableFuture.runAsync(sweeper::tick);
            awaitBlocked();
            wallets.lockById(transfer, low); // a deadlock if the sweep already locked this one
            transfer.commit();
            sweep.get(10, TimeUnit.SECONDS);
        }

        // Postgres may cancel either side; if it was the sweep, the holds are still active
        assertEquals(2, count("holds WHERE status = 'EXPIRED'"));
    }

    @Test
    void stopEndsTheSweepAfterTheRunningBatch() throws Exception {
        UUID owner = wallet(UUID.randomUUID());
        for (int i = 0; i < 3 * BATCH; i++) {
            hold(owner, 1, -60);
        }
        try (Connection other = TestDb.open()) {
            other.setAutoCommit(false);
            wallets.lockById(other, owner);
            CompletableFuture<Void> sweep = CompletableFuture.runAsync(sweeper::tick);
            awaitBlocked();

            sweeper.stop();
            other.commit();
            sweep.get(10, TimeUnit.SECONDS);
        }

        assertEquals(BATCH, count("holds WHERE status = 'EXPIRED'"));
        assertEquals(2 * BATCH, held(owner));
    }

    @Test
    void theSweepRestsThreeTimesAsLongAsABatchTook() throws Exception {
        UUID owner = wallet(UUID.randomUUID());
        for (int i = 0; i < 2 * BATCH; i++) {
            hold(owner, 1, -60);
        }

        sweepWithASlowFirstBatch(owner, 300).get(10, TimeUnit.SECONDS);

        // settled_at is the start of a batch: 300 ms or more of work, then three times that
        long betweenStartsMs = TestDb.queryLong("SELECT (extract(epoch FROM "
                + "max(settled_at) - min(settled_at)) * 1000)::bigint FROM holds");
        assertTrue(betweenStartsMs >= 1_150, "only " + betweenStartsMs + " ms between two batches");
        assertEquals(2 * BATCH, count("holds WHERE status = 'EXPIRED'"));
    }

    @Test
    void stopDoesNotWaitForTheRest() throws Exception {
        UUID owner = wallet(UUID.randomUUID());
        for (int i = 0; i < 2 * BATCH; i++) {
            hold(owner, 1, -60);
        }
        CompletableFuture<Void> sweep = sweepWithASlowFirstBatch(owner, 1_500); // rests 4.5 s
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (count("holds WHERE status = 'EXPIRED'") < BATCH) {
            assertTrue(System.nanoTime() < deadline, "the first batch must finish");
            Thread.sleep(10);
        }

        sweeper.stop();
        sweep.get(2, TimeUnit.SECONDS);

        assertEquals(BATCH, count("holds WHERE status = 'EXPIRED'"));
    }

    private CompletableFuture<Void> sweepWithASlowFirstBatch(UUID walletId, long millis)
            throws Exception {
        try (Connection other = TestDb.open()) {
            other.setAutoCommit(false);
            wallets.lockById(other, walletId);
            CompletableFuture<Void> sweep = CompletableFuture.runAsync(sweeper::tick);
            awaitBlocked();
            Thread.sleep(millis);
            other.commit();
            return sweep;
        }
    }

    private UUID wallet(UUID id) throws SQLException {
        try (Connection conn = TestDb.open()) {
            wallets.insert(conn, new Wallet(id, "sweep-test", 1000, 0));
        }
        return id;
    }

    private UUID hold(UUID walletId, long amount, int expiresInSeconds) throws SQLException {
        try (Connection conn = TestDb.open()) {
            wallets.applyDeltas(conn, walletId, 0, amount);
            return holds.insert(conn, UUID.randomUUID(), walletId, amount, expiresInSeconds).id();
        }
    }

    private static void awaitBlocked() throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (count("pg_locks WHERE NOT granted") == 0) {
            assertTrue(System.nanoTime() < deadline, "the sweep must reach the locked wallet");
            Thread.sleep(10);
        }
    }

    private static long held(UUID walletId) {
        return TestDb.queryLong("SELECT held_amount FROM wallets WHERE id = '" + walletId + "'");
    }

    private static String status(UUID holdId) throws SQLException {
        try (Connection conn = TestDb.open(); PreparedStatement ps = conn.prepareStatement(
                "SELECT status FROM holds WHERE id = ?")) {
            ps.setObject(1, holdId);
            try (var rs = ps.executeQuery()) {
                rs.next();
                return rs.getString(1);
            }
        }
    }

    private static long count(String fromWhere) {
        return TestDb.queryLong("SELECT count(*) FROM " + fromWhere);
    }
}
