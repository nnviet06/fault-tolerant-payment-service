package com.nnviet.payment.config;

import java.util.Map;

/**
 * Settings read from env vars. Defaults match docker-compose.yml, so the app runs with no setup.
 */
public record AppConfig(
        String dbHost,
        int dbPort,
        String dbName,
        String dbUser,
        String dbPassword,
        int dbPoolSize,
        String redisHost,
        int redisPort,
        int idemCacheTtlSeconds,
        int httpPort,
        int requestThreads,
        long shutdownTimeoutMs,
        long relayIntervalMs,
        int relayBatchSize,
        long relayPublishTimeoutMs,
        long relayLeaseMs,
        int relayPublishThreads,
        int relayMaxAttempts,
        long relayRetryBaseMs,
        long relayRetryMaxMs,
        long sweepIntervalMs,
        int sweepBatchSize,
        String publisher,
        String eventSinkPath,
        String publisherFault,
        String kafkaBootstrap,
        String kafkaTopic,
        long kafkaMaxBlockMs,
        long kafkaRequestTimeoutMs,
        long kafkaDeliveryTimeoutMs) {

    public AppConfig {
        if (requestThreads < 1) {
            throw new IllegalArgumentException("REQUEST_THREADS must be at least 1");
        }
        if (sweepBatchSize < 1) {
            throw new IllegalArgumentException("SWEEP_BATCH_SIZE must be at least 1");
        }
    }

    public static AppConfig fromEnv() {
        return from(System.getenv());
    }

    public static AppConfig from(Map<String, String> vars) {
        return new AppConfig(
                env(vars, "DB_HOST", "localhost"),
                envInt(vars, "DB_PORT", 5432),
                env(vars, "DB_NAME", "userdb"),
                env(vars, "DB_USER", "user123"),
                env(vars, "DB_PASSWORD", "user123"),
                envInt(vars, "DB_POOL_SIZE", 16),
                env(vars, "REDIS_HOST", "localhost"),
                envInt(vars, "REDIS_PORT", 6379),
                envInt(vars, "IDEM_CACHE_TTL_SECONDS", 86_400),
                envInt(vars, "HTTP_PORT", 8080),
                // above DB_POOL_SIZE: a thread waiting for Redis holds no connection
                envInt(vars, "REQUEST_THREADS", 32),
                // Docker must wait longer than this before it kills: docker run --stop-timeout
                envInt(vars, "SHUTDOWN_TIMEOUT_MS", 5_000),
                envInt(vars, "RELAY_INTERVAL_MS", 250),
                envInt(vars, "RELAY_BATCH_SIZE", 50),
                envInt(vars, "RELAY_PUBLISH_TIMEOUT_MS", 5_000),
                envInt(vars, "RELAY_LEASE_MS", 30_000),
                envInt(vars, "RELAY_PUBLISH_THREADS", 4),
                envInt(vars, "RELAY_MAX_ATTEMPTS", 20),
                envInt(vars, "RELAY_RETRY_BASE_MS", 1_000),
                envInt(vars, "RELAY_RETRY_MAX_MS", 300_000),
                envInt(vars, "SWEEP_INTERVAL_MS", 1_000),
                envInt(vars, "SWEEP_BATCH_SIZE", 100),
                env(vars, "PUBLISHER", "log"),
                env(vars, "EVENT_SINK_PATH", "target/events.jsonl"),
                env(vars, "PUBLISHER_FAULT", ""),
                env(vars, "KAFKA_BOOTSTRAP", "localhost:9092"),
                env(vars, "KAFKA_TOPIC", "payment-events"),
                // together under RELAY_PUBLISH_TIMEOUT_MS, checked at boot
                envInt(vars, "KAFKA_MAX_BLOCK_MS", 1_000),
                envInt(vars, "KAFKA_REQUEST_TIMEOUT_MS", 1_500),
                envInt(vars, "KAFKA_DELIVERY_TIMEOUT_MS", 2_500));
    }

    public String jdbcUrl() {
        return "jdbc:postgresql://%s:%d/%s".formatted(dbHost, dbPort, dbName);
    }

    public String redisUri() {
        return "redis://%s:%d".formatted(redisHost, redisPort);
    }

    private static String env(Map<String, String> vars, String name, String fallback) {
        String v = vars.get(name);
        return (v == null || v.isBlank()) ? fallback : v;
    }

    private static int envInt(Map<String, String> vars, String name, int fallback) {
        String v = vars.get(name);
        if (v == null || v.isBlank()) {
            return fallback;
        }
        return Integer.parseInt(v.trim());
    }
}
