package com.nnviet.payment.common.db;

import com.nnviet.payment.common.bench.PhaseTimings;
import com.nnviet.payment.common.bench.PhaseTimings.Mark;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.SQLException;

/**
 * The transaction boundary: one workflow = one connection = one transaction.
 * Every task gets the same connection, so balance, ledger, outbox and idempotency commit together.
 */
public class Tx {

    @FunctionalInterface
    public interface TxBlock<T> {
        T run(Connection conn) throws Exception;
    }

    private final DataSource dataSource;

    public Tx(DataSource dataSource) {
        this.dataSource = dataSource;
    }

    /**
     * Runs the block, then commits; an exception from it rolls everything back and is rethrown.
     * Blocks the calling thread, so never call it on the event loop.
     */
    public <T> T inTx(TxBlock<T> block) throws Exception {
        PhaseTimings timings = PhaseTimings.global(); // no-op unless BENCH_TIMING=true
        try {
            timings.mark(Mark.CONN_START);
            try (Connection conn = dataSource.getConnection()) {
                timings.mark(Mark.CONN_END);
                conn.setAutoCommit(false);
                try {
                    T result = block.run(conn);
                    timings.mark(Mark.COMMIT_START);
                    conn.commit();
                    timings.mark(Mark.COMMIT_END);
                    timings.recordIfComplete();
                    return result;
                } catch (Exception e) {
                    rollbackQuietly(conn);
                    throw e;
                } finally {
                    conn.setAutoCommit(true);
                }
            }
        } finally {
            timings.clear();
        }
    }

    private static void rollbackQuietly(Connection conn) {
        try {
            conn.rollback();
        } catch (SQLException ignored) {
            // the original exception is the one worth surfacing
        }
    }
}
