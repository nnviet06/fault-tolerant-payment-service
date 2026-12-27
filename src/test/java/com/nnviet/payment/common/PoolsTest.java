package com.nnviet.payment.common;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class PoolsTest {

    private final CountDownLatch release = new CountDownLatch(1);

    @AfterEach
    void releaseThreads() {
        release.countDown();
    }

    @Test
    void aBusyDropWhenBusyThreadDropsTheTaskAndTakesALaterOne() throws Exception {
        ExecutorService pool = Pools.dropWhenBusy("test");
        AtomicInteger runs = new AtomicInteger();
        block(pool);
        for (int i = 0; i < 10; i++) {
            pool.execute(runs::incrementAndGet);
        }
        release.countDown();

        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (runs.get() == 0 && System.nanoTime() < deadline) {
            pool.execute(runs::incrementAndGet);
            Thread.sleep(5);
        }
        assertTrue(Pools.drain(List.of(pool), 5_000));
        assertTrue(runs.get() > 0, "a later task must run");
        assertTrue(runs.get() < 10, "tasks sent while busy must be dropped, not queued");
    }

    @Test
    void drainRunsQueuedTasksAndRefusesNewOnes() throws Exception {
        ExecutorService pool = Pools.queued("test", 1);
        AtomicBoolean queuedRan = new AtomicBoolean();
        block(pool);
        pool.execute(() -> queuedRan.set(true));

        assertFalse(Pools.drain(List.of(pool), 50), "the first task still runs");
        assertThrows(RejectedExecutionException.class, () -> pool.execute(() -> { }));

        release.countDown();
        assertTrue(Pools.drain(List.of(pool), 5_000));
        assertTrue(queuedRan.get());
    }

    @Test
    void drainSharesOneTimeLimitAndInterruptsNothing() throws Exception {
        List<ExecutorService> pools = List.of(
                Pools.queued("a", 1), Pools.queued("b", 1), Pools.queued("c", 1));
        AtomicInteger interrupted = new AtomicInteger();
        for (ExecutorService pool : pools) {
            block(pool, interrupted);
        }

        long start = System.nanoTime();
        assertFalse(Pools.drain(pools, 500));
        long tookMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);

        assertTrue(tookMs >= 500 && tookMs < 1_000, "one limit for all, took " + tookMs + " ms");
        assertEquals(0, interrupted.get());
    }

    private void block(ExecutorService pool) throws InterruptedException {
        block(pool, new AtomicInteger());
    }

    /** Keeps one thread of the pool busy until release. */
    private void block(ExecutorService pool, AtomicInteger interrupted)
            throws InterruptedException {
        CountDownLatch started = new CountDownLatch(1);
        pool.execute(() -> {
            started.countDown();
            try {
                release.await();
            } catch (InterruptedException e) {
                interrupted.incrementAndGet();
            }
        });
        assertTrue(started.await(5, TimeUnit.SECONDS));
    }
}
