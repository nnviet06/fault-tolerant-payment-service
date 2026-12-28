package com.nnviet.payment;

import com.nnviet.payment.common.Pools;
import com.nnviet.payment.common.bench.PhaseTimings;
import com.nnviet.payment.common.db.Tx;
import com.nnviet.payment.common.errors.ErrorMapper;
import com.nnviet.payment.common.idempotency.IdempotencyCache;
import com.nnviet.payment.common.idempotency.IdempotencyRepository;
import com.nnviet.payment.common.idempotency.IdempotencyService;
import com.nnviet.payment.common.web.Web;
import com.nnviet.payment.config.AppConfig;
import com.nnviet.payment.config.DataSources;
import com.nnviet.payment.ledger.HoldRepository;
import com.nnviet.payment.ledger.LedgerHandler;
import com.nnviet.payment.ledger.LedgerRepository;
import com.nnviet.payment.ledger.task.AcquireHoldTask;
import com.nnviet.payment.ledger.task.AppendLedgerEntryTask;
import com.nnviet.payment.ledger.task.SettleHoldTask;
import com.nnviet.payment.ledger.task.ValidateBalanceTask;
import com.nnviet.payment.ledger.workflow.CommitHoldWorkflow;
import com.nnviet.payment.ledger.workflow.DepositWorkflow;
import com.nnviet.payment.ledger.workflow.ExpireHoldsWorkflow;
import com.nnviet.payment.ledger.workflow.HoldWorkflow;
import com.nnviet.payment.ledger.workflow.RollbackHoldWorkflow;
import com.nnviet.payment.ledger.workflow.TransferWorkflow;
import com.nnviet.payment.ledger.workflow.WithdrawWorkflow;
import com.nnviet.payment.outbox.EventPublisher;
import com.nnviet.payment.outbox.FaultyEventPublisher;
import com.nnviet.payment.outbox.FileEventPublisher;
import com.nnviet.payment.outbox.KafkaEventPublisher;
import com.nnviet.payment.outbox.KafkaSettings;
import com.nnviet.payment.outbox.LoggingEventPublisher;
import com.nnviet.payment.outbox.OutboxRelay;
import com.nnviet.payment.outbox.OutboxRepository;
import com.nnviet.payment.outbox.OutboxWriter;
import com.nnviet.payment.wallet.WalletHandler;
import com.nnviet.payment.wallet.WalletRepository;
import com.nnviet.payment.wallet.WalletService;
import com.zaxxer.hikari.HikariDataSource;
import io.vertx.core.AbstractVerticle;
import io.vertx.core.Future;
import io.vertx.core.Promise;
import io.vertx.core.json.JsonObject;
import io.vertx.ext.web.Router;
import io.vertx.ext.web.RoutingContext;
import io.vertx.ext.web.handler.BodyHandler;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutorService;

/**
 * Wires the service: pools, repositories, tasks, workflows, routes, relay and hold sweeper.
 * Construction and shutdown order only; no business logic lives here.
 */
public class MainVerticle extends AbstractVerticle {

    private static final Logger log = LoggerFactory.getLogger(MainVerticle.class);

    private final AppConfig config;
    // relay and sweeper: one thread each, so a slow publish never delays hold expiry
    private final ExecutorService relayThread = Pools.dropWhenBusy("outbox-relay");
    private final ExecutorService sweeperThread = Pools.dropWhenBusy("hold-sweeper");
    private final ExecutorService requestThreads;
    private final List<Long> timers = new ArrayList<>();
    private HikariDataSource dataSource;
    private KafkaEventPublisher kafkaPublisher;

    public MainVerticle(AppConfig config) {
        this.config = config;
        this.requestThreads = Pools.queued("request", config.requestThreads());
    }

    @Override
    public void start(Promise<Void> started) {
        // blocking JDBC: keep it off the event loop
        vertx.executeBlocking(() -> {
            HikariDataSource ds = DataSources.createPool(config);
            DataSources.applySchema(ds);
            return ds;
        }, false).compose(ds -> {
            this.dataSource = ds;
            return startService(ds);
        }).onComplete(started);
    }

    private Future<Void> startService(HikariDataSource ds) {
        Tx tx = new Tx(ds);

        WalletRepository walletRepo = new WalletRepository();
        LedgerRepository ledgerRepo = new LedgerRepository();
        HoldRepository holdRepo = new HoldRepository();
        OutboxRepository outboxRepo = new OutboxRepository();
        IdempotencyRepository idemRepo = new IdempotencyRepository();
        OutboxWriter outboxWriter = new OutboxWriter();

        ValidateBalanceTask validateBalance = new ValidateBalanceTask();
        AcquireHoldTask acquireHold = new AcquireHoldTask(walletRepo, holdRepo);
        SettleHoldTask settleHold = new SettleHoldTask(walletRepo, holdRepo);
        AppendLedgerEntryTask appendEntry = new AppendLedgerEntryTask(ledgerRepo);

        DepositWorkflow deposit = new DepositWorkflow(walletRepo, appendEntry, outboxWriter);
        WithdrawWorkflow withdraw =
                new WithdrawWorkflow(walletRepo, validateBalance, appendEntry, outboxWriter);
        TransferWorkflow transfer = new TransferWorkflow(
                walletRepo, validateBalance, appendEntry, outboxWriter);
        HoldWorkflow hold =
                new HoldWorkflow(walletRepo, validateBalance, acquireHold, outboxWriter);
        CommitHoldWorkflow commitHold = new CommitHoldWorkflow(
                walletRepo, holdRepo, settleHold, appendEntry, outboxWriter);
        RollbackHoldWorkflow rollbackHold =
                new RollbackHoldWorkflow(walletRepo, holdRepo, settleHold, outboxWriter);
        ExpireHoldsWorkflow expireHolds = new ExpireHoldsWorkflow(
                tx, holdRepo, walletRepo, settleHold, outboxWriter,
                config.sweepBatchSize());

        IdempotencyCache cache = new IdempotencyCache(
                DataSources.createRedis(vertx, config), config.idemCacheTtlSeconds());
        IdempotencyService idempotency = new IdempotencyService(tx, idemRepo, cache);

        EventPublisher publisher = createPublisher();
        if (!config.publisherFault().isEmpty()) {
            publisher = FaultyEventPublisher.wrap(publisher, config.publisherFault());
        }
        OutboxRelay relay = new OutboxRelay(tx, outboxRepo, publisher, new OutboxRelay.Settings(
                config.relayBatchSize(), config.relayPublishTimeoutMs(),
                config.relayLeaseMs(), config.relayPublishThreads(), config.relayMaxAttempts(),
                config.relayRetryBaseMs(), config.relayRetryMaxMs()));

        WalletHandler walletHandler = new WalletHandler(new WalletService(tx, walletRepo));
        LedgerHandler ledgerHandler = new LedgerHandler(tx, idempotency, ledgerRepo,
                deposit, withdraw, transfer, hold, commitHold, rollbackHold);

        Router router = Router.router(vertx);
        router.route().handler(BodyHandler.create());
        router.route().failureHandler(ErrorMapper::handle);
        walletHandler.register(router, requestThreads);
        ledgerHandler.register(router, requestThreads);
        router.get("/health")
                .handler(Web.blocking(requestThreads, ctx -> health(ctx, tx, cache)));
        registerBenchRoutes(router);

        return vertx.createHttpServer()
                .requestHandler(router)
                .listen(config.httpPort())
                // map, not onSuccess: a timer that cannot start must fail the start
                .map(server -> {
                    every(config.relayIntervalMs(), relayThread, relay::tick);
                    every(config.sweepIntervalMs(), sweeperThread, expireHolds::tick);
                    log.info("payment service listening on port {}, relay every {} ms, "
                                    + "hold sweep every {} ms (batch {})", config.httpPort(),
                            config.relayIntervalMs(), config.sweepIntervalMs(),
                            config.sweepBatchSize());
                    return null;
                });
    }

    /** Hands the tick to its thread; it is skipped while the previous one still runs. */
    private void every(long intervalMs, ExecutorService thread, Runnable tick) {
        timers.add(vertx.setPeriodic(intervalMs, timerId -> thread.execute(tick)));
    }

    /** PUBLISHER picks where events go: kafka, file (torture sink) or log (default). */
    private EventPublisher createPublisher() {
        switch (config.publisher().toLowerCase()) {
            case "kafka" -> {
                KafkaSettings kafka = new KafkaSettings(config.kafkaBootstrap(),
                        config.kafkaTopic(), config.kafkaMaxBlockMs(),
                        config.kafkaRequestTimeoutMs(), config.kafkaDeliveryTimeoutMs());
                kafka.checkFitsWithin(config.relayPublishTimeoutMs());
                kafkaPublisher = KafkaEventPublisher.create(kafka);
                return kafkaPublisher;
            }
            case "file" -> {
                return new FileEventPublisher(config.eventSinkPath());
            }
            default -> {
                return new LoggingEventPublisher();
            }
        }
    }

    /** Timing endpoints for benchmarks; registered only with BENCH_TIMING=true. */
    private void registerBenchRoutes(Router router) {
        PhaseTimings timings = PhaseTimings.global();
        if (!timings.enabled()) {
            return;
        }
        router.get("/debug/timings").handler(ctx ->
                Web.respondJson(ctx, 200, timings.snapshot()));
        router.post("/debug/timings/reset").handler(ctx -> {
            timings.reset();
            Web.respondJson(ctx, 200, new JsonObject().put("reset", true));
        });
        log.warn("BENCH_TIMING=true: phase timings enabled, /debug/timings exposed");
    }

    /** DB down returns 503; Redis down is reported but still 200, since it is only a cache. */
    private static void health(RoutingContext ctx, Tx tx, IdempotencyCache cache) {
        try {
            tx.inTx(conn -> {
                try (var stmt = conn.createStatement()) {
                    return stmt.execute("SELECT 1");
                }
            });
        } catch (Exception e) {
            Web.respondJson(ctx, 503, new JsonObject().put("status", "DOWN").put("db", "DOWN"));
            return;
        }
        Web.respondJson(ctx, 200, new JsonObject()
                .put("status", "UP").put("db", "UP").put("redis", cache.isUp() ? "UP" : "DOWN"));
    }

    @Override
    public void stop(Promise<Void> stopped) {
        // waits for running work, so keep it off the event loop, which still sends the responses
        vertx.<Void>executeBlocking(() -> {
            stopInOrder();
            return null;
        }, false).onComplete(stopped);
    }

    /** No new work, then wait for running work up to the timeout, then close what it uses. */
    private void stopInOrder() throws InterruptedException {
        timers.forEach(vertx::cancelTimer);
        if (!Pools.drain(List.of(requestThreads, relayThread, sweeperThread),
                config.shutdownTimeoutMs())) {
            log.warn("work still running after {} ms, closing anyway", config.shutdownTimeoutMs());
        }
        try {
            if (kafkaPublisher != null) {
                kafkaPublisher.close();
            }
        } finally {
            dataSource.close();
        }
    }
}
