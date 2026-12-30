package com.nnviet.payment;

import com.nnviet.payment.common.Pools;
import com.nnviet.payment.config.AppConfig;
import com.nnviet.payment.ledger.workflow.ExpireHoldsWorkflow;
import com.nnviet.payment.outbox.OutboxRelay;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.web.server.context.WebServerApplicationContext;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Runs the outbox relay and the hold sweeper on timers, one thread each, so a slow publish never
 * delays hold expiry. A tick is skipped while the previous one still runs.
 */
@Component
public class BackgroundJobs implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(BackgroundJobs.class);

    private final AppConfig config;
    private final OutboxRelay relay;
    private final ExpireHoldsWorkflow expireHolds;
    private final ExecutorService relayThread = Pools.dropWhenBusy("outbox-relay");
    private final ExecutorService sweeperThread = Pools.dropWhenBusy("hold-sweeper");
    private final ScheduledExecutorService timer = Executors.newSingleThreadScheduledExecutor(
            task -> Pools.daemon(task, "timer"));
    private volatile boolean running;

    public BackgroundJobs(AppConfig config, OutboxRelay relay, ExpireHoldsWorkflow expireHolds) {
        this.config = config;
        this.relay = relay;
        this.expireHolds = expireHolds;
    }

    @Override
    public void start() {
        running = true; // first, so a start that fails halfway is stopped too
        every(config.relayIntervalMs(), relayThread, relay::tick);
        every(config.sweepIntervalMs(), sweeperThread, expireHolds::tick);
        log.info("relay every {} ms, hold sweep every {} ms (batch {})", config.relayIntervalMs(),
                config.sweepIntervalMs(), config.sweepBatchSize());
    }

    private void every(long intervalMs, ExecutorService thread, Runnable tick) {
        timer.scheduleAtFixedRate(() -> thread.execute(tick), intervalMs, intervalMs,
                TimeUnit.MILLISECONDS);
    }

    /** Same phase as the web server, so ticks and requests share one wait for running work. */
    @Override
    public int getPhase() {
        return WebServerApplicationContext.GRACEFUL_SHUTDOWN_PHASE;
    }

    @Override
    public void stop(Runnable stopped) {
        // on its own thread, or the web server would start its wait only after this one
        Pools.daemon(() -> {
            stop();
            stopped.run();
        }, "stop-jobs").start();
    }

    @Override
    public void stop() {
        expireHolds.stop();
        timer.shutdownNow();
        try {
            if (!Pools.drain(List.of(relayThread, sweeperThread), config.shutdownTimeoutMs())) {
                log.warn("relay or sweeper still running after {} ms", config.shutdownTimeoutMs());
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        running = false;
    }

    @Override
    public boolean isRunning() {
        return running;
    }
}
