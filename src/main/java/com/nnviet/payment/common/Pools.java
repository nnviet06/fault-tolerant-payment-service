package com.nnviet.payment.common;

import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.RejectedExecutionHandler;
import java.util.concurrent.SynchronousQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/** Thread pools for blocking work, named so a thread dump shows who is waiting. */
public final class Pools {

    private Pools() {
    }

    /** A task that finds every thread busy is rejected at once. */
    public static ExecutorService unqueued(String name, int threads) {
        return pool(name, threads, new ThreadPoolExecutor.AbortPolicy());
    }

    /** One thread; a task that finds it busy is dropped, so runs never overlap or pile up. */
    public static ExecutorService dropWhenBusy(String name) {
        return pool(name, 1, new ThreadPoolExecutor.DiscardPolicy());
    }

    /**
     * Refuses new tasks, then waits for the accepted ones, up to timeoutMs for all pools together.
     * False if some are still running; they are not interrupted.
     */
    public static boolean drain(List<ExecutorService> pools, long timeoutMs)
            throws InterruptedException {
        pools.forEach(ExecutorService::shutdown);
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMs);
        boolean drained = true;
        for (ExecutorService pool : pools) {
            drained &= pool.awaitTermination(deadline - System.nanoTime(), TimeUnit.NANOSECONDS);
        }
        return drained;
    }

    /** Not started; does not keep the JVM alive. */
    public static Thread daemon(Runnable task, String name) {
        Thread thread = new Thread(task, name);
        thread.setDaemon(true);
        return thread;
    }

    private static ExecutorService pool(String name, int threads,
                                        RejectedExecutionHandler whenFull) {
        if (threads < 1) {
            throw new IllegalArgumentException(name + " pool needs at least 1 thread");
        }
        AtomicInteger threadNo = new AtomicInteger();
        return new ThreadPoolExecutor(threads, threads, 0, TimeUnit.MILLISECONDS,
                new SynchronousQueue<>(),
                task -> daemon(task, name + "-" + threadNo.incrementAndGet()), whenFull);
    }
}
