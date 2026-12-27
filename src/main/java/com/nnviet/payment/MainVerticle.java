package com.nnviet.payment;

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
import io.smallrye.mutiny.Uni;
import io.smallrye.mutiny.vertx.core.AbstractVerticle;
import io.vertx.core.json.JsonObject;
import io.vertx.mutiny.core.WorkerExecutor;
import io.vertx.mutiny.ext.web.Router;
import io.vertx.mutiny.ext.web.RoutingContext;
import io.vertx.mutiny.ext.web.handler.BodyHandler;
import io.vertx.mutiny.redis.client.RedisAPI;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.List;

/**
 * Wires the service: pools, repositories, tasks, workflows, routes, relay and hold sweeper.
 * Construction only; no logic lives here.
 */
public class MainVerticle extends AbstractVerticle {

    private static final Logger log = LoggerFactory.getLogger(MainVerticle.class);

    private HikariDataSource dataSource;
    private KafkaEventPublisher kafkaPublisher;

    @Override
    public Uni<Void> asyncStart() {
        AppConfig config = AppConfig.fromEnv();
        // blocking JDBC: keep it off the event loop
        return vertx.executeBlocking(() -> {
            HikariDataSource ds = DataSources.createPool(config);
            DataSources.applySchema(ds);
            return ds;
        }, false).chain(ds -> {
            this.dataSource = ds;
            return startService(config, ds);
        });
    }

    private Uni<Void> startService(AppConfig config, HikariDataSource ds) {
        // one worker per connection; the relay thread also borrows one, for short statements
        WorkerExecutor dbWorkers =
                vertx.createSharedWorkerExecutor("db-worker", config.dbPoolSize());
        Tx tx = new Tx(ds, dbWorkers);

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
                config.sweepIntervalMs(), config.sweepBatchSize());

        RedisAPI redis = DataSources.createRedis(vertx, config);
        IdempotencyCache cache = new IdempotencyCache(redis, config.idemCacheTtlSeconds());
        IdempotencyService idempotency = new IdempotencyService(tx, idemRepo, cache);

        EventPublisher publisher = createPublisher(config);
        if (!config.publisherFault().isEmpty()) {
            publisher = FaultyEventPublisher.wrap(publisher, config.publisherFault());
        }
        OutboxRelay relay = new OutboxRelay(tx, outboxRepo, publisher, new OutboxRelay.Settings(
                config.relayIntervalMs(), config.relayBatchSize(), config.relayPublishTimeoutMs(),
                config.relayLeaseMs(), config.relayPublishThreads(), config.relayMaxAttempts(),
                config.relayRetryBaseMs(), config.relayRetryMaxMs()));

        WalletHandler walletHandler = new WalletHandler(new WalletService(tx, walletRepo));
        LedgerHandler ledgerHandler = new LedgerHandler(tx, idempotency, ledgerRepo,
                deposit, withdraw, transfer, hold, commitHold, rollbackHold);

        Router router = Router.router(vertx);
        router.route().handler(BodyHandler.create());
        router.route().failureHandler(ErrorMapper::handle);
        walletHandler.register(router);
        ledgerHandler.register(router);
        router.get("/health").handler(ctx -> health(ctx, tx, redis));
        registerBenchRoutes(router);

        return vertx.createHttpServer()
                .requestHandler(router::handle)
                .listen(config.httpPort())
                .invoke(server -> {
                    relay.start(vertx);
                    expireHolds.start(vertx);
                    log.info("payment service listening on port {}", config.httpPort());
                })
                .replaceWithVoid();
    }

    /** PUBLISHER picks where events go: kafka, file (torture sink) or log (default). */
    private EventPublisher createPublisher(AppConfig config) {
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
    private void health(RoutingContext ctx, Tx tx, RedisAPI redis) {
        tx.inTx(conn -> {
            try (var stmt = conn.createStatement()) {
                stmt.execute("SELECT 1");
            }
            return true;
        }).chain(dbOk -> redis.ping(List.of())
                .ifNoItem().after(Duration.ofMillis(250)).fail()
                .map(response -> "UP")
                .onFailure().recoverWithItem("DOWN")
        ).subscribe().with(
                redisStatus -> Web.respondJson(ctx, 200, new JsonObject()
                        .put("status", "UP").put("db", "UP").put("redis", redisStatus)),
                failure -> Web.respondJson(ctx, 503, new JsonObject()
                        .put("status", "DOWN").put("db", "DOWN")));
    }

    @Override
    public Uni<Void> asyncStop() {
        if (dataSource != null) {
            dataSource.close();
        }
        if (kafkaPublisher == null) {
            return Uni.createFrom().voidItem();
        }
        // closing waits for in-flight sends, so keep it off the event loop
        return vertx.executeBlocking(() -> {
            kafkaPublisher.close();
            return null;
        }, false).replaceWithVoid();
    }
}
