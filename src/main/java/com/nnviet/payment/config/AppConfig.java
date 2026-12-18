package com.nnviet.payment.config;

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
        String publisherFault) {

    public static AppConfig fromEnv() {
        return new AppConfig(
                env("DB_HOST", "localhost"),
                envInt("DB_PORT", 5432),
                env("DB_NAME", "userdb"),
                env("DB_USER", "user123"),
                env("DB_PASSWORD", "user123"),
                envInt("DB_POOL_SIZE", 16),
                env("REDIS_HOST", "localhost"),
                envInt("REDIS_PORT", 6379),
                envInt("IDEM_CACHE_TTL_SECONDS", 86_400),
                envInt("HTTP_PORT", 8080),
                envInt("RELAY_INTERVAL_MS", 250),
                envInt("RELAY_BATCH_SIZE", 50),
                envInt("RELAY_PUBLISH_TIMEOUT_MS", 5_000),
                envInt("RELAY_LEASE_MS", 30_000),
                envInt("RELAY_PUBLISH_THREADS", 4),
                envInt("RELAY_MAX_ATTEMPTS", 20),
                envInt("RELAY_RETRY_BASE_MS", 1_000),
                envInt("RELAY_RETRY_MAX_MS", 300_000),
                envInt("SWEEP_INTERVAL_MS", 1_000),
                envInt("SWEEP_BATCH_SIZE", 100),
                env("PUBLISHER", "log"),
                env("EVENT_SINK_PATH", "target/events.jsonl"),
                env("PUBLISHER_FAULT", ""));
    }

    public String jdbcUrl() {
        return "jdbc:postgresql://%s:%d/%s".formatted(dbHost, dbPort, dbName);
    }

    public String redisUri() {
        return "redis://%s:%d".formatted(redisHost, redisPort);
    }

    private static String env(String name, String fallback) {
        String v = System.getenv(name);
        return (v == null || v.isBlank()) ? fallback : v;
    }

    private static int envInt(String name, int fallback) {
        String v = System.getenv(name);
        if (v == null || v.isBlank()) {
            return fallback;
        }
        return Integer.parseInt(v.trim());
    }
}
