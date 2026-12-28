package com.nnviet.payment.config;

import com.nnviet.payment.common.db.Tx;
import com.nnviet.payment.common.idempotency.IdempotencyCache;
import com.nnviet.payment.common.idempotency.IdempotencyRepository;
import com.nnviet.payment.common.idempotency.IdempotencyService;
import com.nnviet.payment.common.idempotency.RedisConnection;
import com.nnviet.payment.ledger.HoldRepository;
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
import com.nnviet.payment.wallet.WalletRepository;
import com.nnviet.payment.wallet.WalletService;
import com.zaxxer.hikari.HikariDataSource;
import org.springframework.boot.tomcat.TomcatConnectorCustomizer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Import;

/**
 * Builds the service. The imported classes know nothing of Spring; it only passes them to each
 * other's constructors. Classes that need settings have a method below.
 */
@Configuration(proxyBeanMethods = false)
@Import({
        WalletRepository.class, LedgerRepository.class, HoldRepository.class,
        OutboxRepository.class, OutboxWriter.class, IdempotencyRepository.class,
        ValidateBalanceTask.class, AppendLedgerEntryTask.class,
        AcquireHoldTask.class, SettleHoldTask.class,
        DepositWorkflow.class, WithdrawWorkflow.class, TransferWorkflow.class,
        HoldWorkflow.class, CommitHoldWorkflow.class, RollbackHoldWorkflow.class,
        Tx.class, IdempotencyService.class, WalletService.class
})
public class Wiring {

    @Bean
    HikariDataSource dataSource(AppConfig config) throws Exception {
        HikariDataSource pool = DataSources.createPool(config);
        DataSources.applySchema(pool);
        return pool;
    }

    @Bean
    RedisConnection redis(AppConfig config) {
        return RedisConnection.open(config.redisUri());
    }

    @Bean
    IdempotencyCache idempotencyCache(RedisConnection redis, AppConfig config) {
        return new IdempotencyCache(redis, config.idemCacheTtlSeconds());
    }

    @Bean
    ExpireHoldsWorkflow expireHolds(Tx tx, HoldRepository holds, WalletRepository wallets,
                                    SettleHoldTask settleHold, OutboxWriter outbox,
                                    AppConfig config) {
        return new ExpireHoldsWorkflow(
                tx, holds, wallets, settleHold, outbox, config.sweepBatchSize());
    }

    /** PUBLISHER picks where events go: kafka, file (torture sink) or log (default). */
    @Bean
    EventPublisher eventPublisher(AppConfig config) {
        return switch (config.publisher().toLowerCase()) {
            case "kafka" -> {
                KafkaSettings kafka = new KafkaSettings(config.kafkaBootstrap(),
                        config.kafkaTopic(), config.kafkaMaxBlockMs(),
                        config.kafkaRequestTimeoutMs(), config.kafkaDeliveryTimeoutMs());
                kafka.checkFitsWithin(config.relayPublishTimeoutMs());
                yield KafkaEventPublisher.create(kafka);
            }
            case "file" -> new FileEventPublisher(config.eventSinkPath());
            default -> new LoggingEventPublisher();
        };
    }

    @Bean
    OutboxRelay outboxRelay(Tx tx, OutboxRepository repository, EventPublisher publisher,
                            AppConfig config) {
        // wrapped here, not in the publisher bean: Spring closes the bean, i.e. the real publisher
        EventPublisher used = config.publisherFault().isEmpty()
                ? publisher : FaultyEventPublisher.wrap(publisher, config.publisherFault());
        return new OutboxRelay(tx, repository, used, new OutboxRelay.Settings(
                config.relayBatchSize(), config.relayPublishTimeoutMs(),
                config.relayLeaseMs(), config.relayPublishThreads(), config.relayMaxAttempts(),
                config.relayRetryBaseMs(), config.relayRetryMaxMs()));
    }

    /** Tomcat would wait 5 s more for a stuck request after the shutdown timeout has passed. */
    @Bean
    TomcatConnectorCustomizer noSecondWaitOnStop() {
        return connector -> connector.setProperty("executorTerminationTimeoutMillis", "0");
    }
}
