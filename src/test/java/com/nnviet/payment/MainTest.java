package com.nnviet.payment;

import com.nnviet.payment.config.AppConfig;
import com.nnviet.payment.testsupport.Json;
import com.nnviet.payment.testsupport.TestDb;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.context.ConfigurableApplicationContext;

import java.io.IOException;
import java.net.ConnectException;
import java.net.Socket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.sql.Connection;
import java.sql.Statement;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Start and stop of the whole service; a deposit is kept running by locking its wallet row. */
class MainTest {

    private static final int PORT = 8196;
    private static final HttpClient HTTP = HttpClient.newHttpClient();

    private ConfigurableApplicationContext service;
    private Connection locker;

    @BeforeEach
    void setUp() throws Exception {
        Assumptions.assumeTrue(TestDb.available(), TestDb.SKIP_MESSAGE);
        TestDb.ensureSchema();
        TestDb.truncateAll();
    }

    @AfterEach
    void tearDown() throws Exception {
        if (locker != null) {
            locker.close();
        }
        if (service != null) {
            service.close();
        }
    }

    @Test
    void aTimerThatCannotStartFailsTheStart() {
        AppConfig config = AppConfig.from(Map.of("HTTP_PORT", String.valueOf(PORT),
                "DB_POOL_SIZE", "1", "SWEEP_INTERVAL_MS", "0"));

        Exception failure = assertThrows(Exception.class, () -> Main.start(config));

        assertInstanceOf(IllegalArgumentException.class, failure.getCause());
        assertThrows(ConnectException.class, () -> new Socket("localhost", PORT).close());
        assertTrue(Thread.getAllStackTraces().keySet().stream()
                .noneMatch(thread -> thread.getName().equals("timer")), "timer left running");
    }

    @Test
    void springSettingsCannotOverrideAppConfig() throws Exception {
        // a system property ranks above env vars such as SERVER_PORT
        System.setProperty("server.port", "8189");
        try {
            start(300);
            assertTrue(accepts());
        } finally {
            System.clearProperty("server.port");
        }
    }

    @Test
    void aRunningRequestFinishesWhileNewOnesAreRefused() throws Exception {
        start(20_000);
        CompletableFuture<HttpResponse<String>> deposit = depositOnALockedWallet();

        CompletableFuture<Void> stopped = CompletableFuture.runAsync(service::close);
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (accepts()) {
            assertTrue(System.nanoTime() < deadline, "new requests must be refused");
            Thread.sleep(10);
        }
        assertFalse(stopped.isDone(), "must wait for the running deposit");
        assertFalse(deposit.isDone());

        locker.rollback();

        assertEquals(201, deposit.get(5, TimeUnit.SECONDS).statusCode());
        stopped.get(10, TimeUnit.SECONDS);
        assertEquals(1, TestDb.queryLong("SELECT count(*) FROM wallets WHERE balance = 500"));
    }

    @Test
    void aStuckRequestCannotHoldTheStopForeverAndLeavesNothingBehind() throws Exception {
        start(300);
        CompletableFuture<HttpResponse<String>> deposit = depositOnALockedWallet();

        long start = System.nanoTime();
        service.close();
        long tookMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
        assertTrue(tookMs < 4_000, "stop took " + tookMs + " ms");
        locker.rollback();
        // Postgres may need a moment to see that the connection is gone
        deposit.handle((response, failure) -> null).get(10, TimeUnit.SECONDS);
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (TestDb.queryLong("SELECT count(*) FROM pg_locks l JOIN pg_class c "
                + "ON c.oid = l.relation WHERE c.relname = 'wallets'") > 0) {
            assertTrue(System.nanoTime() < deadline, "still running");
            Thread.sleep(20);
        }

        assertEquals(0, TestDb.queryLong("SELECT count(*) FROM ledger_entries"));
        assertEquals(0, TestDb.queryLong("SELECT count(*) FROM idempotency_keys"));
        assertEquals(1, TestDb.queryLong("SELECT count(*) FROM wallets WHERE balance = 0"));
    }

    @Test
    void aStopEndsARunningSweepAfterItsBatch() throws Exception {
        try (Connection conn = TestDb.open(); Statement stmt = conn.createStatement()) {
            stmt.execute("WITH w AS (INSERT INTO wallets (id, owner_name, balance, held_amount) "
                    + "VALUES (gen_random_uuid(), 'stop-test', 100, 5) RETURNING id) "
                    + "INSERT INTO holds (id, wallet_id, amount, status, expires_at) "
                    + "SELECT gen_random_uuid(), id, 1, 'ACTIVE', now() - interval '1 minute' "
                    + "FROM w, generate_series(1, 5)");
        }
        locker = TestDb.open();
        locker.setAutoCommit(false);
        try (Statement stmt = locker.createStatement()) {
            stmt.execute("SELECT 1 FROM wallets FOR UPDATE");
        }
        service = Main.start(AppConfig.from(Map.of("HTTP_PORT", String.valueOf(PORT),
                "SWEEP_INTERVAL_MS", "50", "SWEEP_BATCH_SIZE", "1")));
        await("the sweep must reach the locked wallet",
                () -> TestDb.queryLong("SELECT count(*) FROM pg_locks WHERE NOT granted") > 0);

        CompletableFuture<Void> stopped = CompletableFuture.runAsync(service::close);
        await("the timer must stop", () -> Thread.getAllStackTraces().keySet().stream()
                .noneMatch(thread -> thread.getName().equals("timer")));
        locker.rollback();
        stopped.get(10, TimeUnit.SECONDS);

        assertEquals(1, TestDb.queryLong("SELECT count(*) FROM holds WHERE status = 'EXPIRED'"));
    }

    private static void await(String what, BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (!condition.getAsBoolean()) {
            assertTrue(System.nanoTime() < deadline, what);
            Thread.sleep(10);
        }
    }

    private void start(int shutdownTimeoutMs) throws Exception {
        AppConfig config = AppConfig.from(Map.of("HTTP_PORT", String.valueOf(PORT),
                "SHUTDOWN_TIMEOUT_MS", String.valueOf(shutdownTimeoutMs)));
        service = Main.start(config);
    }

    private static boolean accepts() {
        try (Socket ignored = new Socket("localhost", PORT)) {
            return true;
        } catch (IOException e) {
            return false;
        }
    }

    private CompletableFuture<HttpResponse<String>> depositOnALockedWallet() throws Exception {
        String wallet = Json.text(Json.parse(send("POST", "/wallets",
                Json.object().put("ownerName", "stop-test").toString())
                .get(10, TimeUnit.SECONDS).body()), "id");
        locker = TestDb.open();
        locker.setAutoCommit(false);
        try (Statement stmt = locker.createStatement()) {
            stmt.execute("SELECT 1 FROM wallets WHERE id = '" + wallet + "' FOR UPDATE");
        }
        CompletableFuture<HttpResponse<String>> deposit = send("POST", "/deposits",
                Json.object().put("walletId", wallet).put("amount", 500).toString());
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (TestDb.queryLong("SELECT count(*) FROM pg_locks WHERE NOT granted") == 0) {
            assertTrue(System.nanoTime() < deadline, "the deposit must reach the locked row");
            Thread.sleep(10);
        }
        return deposit;
    }

    private static CompletableFuture<HttpResponse<String>> send(String method, String path,
                                                                String body) {
        return HTTP.sendAsync(HttpRequest.newBuilder(URI.create("http://localhost:" + PORT + path))
                .header("Idempotency-Key", "stop-" + UUID.randomUUID())
                .method(method, body == null ? HttpRequest.BodyPublishers.noBody()
                        : HttpRequest.BodyPublishers.ofString(body))
                .build(), HttpResponse.BodyHandlers.ofString());
    }
}
