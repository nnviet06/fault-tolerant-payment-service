package com.nnviet.payment;

import com.nnviet.payment.config.AppConfig;
import com.nnviet.payment.testsupport.Json;
import com.nnviet.payment.testsupport.TestDb;
import io.vertx.core.Future;
import io.vertx.core.Vertx;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.sql.Connection;
import java.sql.Statement;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Start and stop of the whole service; a deposit is kept running by locking its wallet row. */
class MainVerticleTest {

    private static final int PORT = 8196;
    private static final HttpClient HTTP = HttpClient.newHttpClient();

    private final Vertx vertx = Vertx.vertx();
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
        await(vertx.close(), 20);
    }

    @Test
    void aTimerThatCannotStartFailsTheStart() {
        AppConfig config = AppConfig.from(Map.of("HTTP_PORT", String.valueOf(PORT),
                "DB_POOL_SIZE", "1", "RELAY_INTERVAL_MS", "0"));

        ExecutionException failure = assertThrows(ExecutionException.class,
                () -> await(vertx.deployVerticle(new MainVerticle(config)), 30));

        assertInstanceOf(IllegalArgumentException.class, failure.getCause());
    }

    @Test
    void aRunningRequestFinishesWhileNewOnesAreRefused() throws Exception {
        start(20_000);
        CompletableFuture<HttpResponse<String>> deposit = depositOnALockedWallet();

        Future<Void> stopped = vertx.close();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        int status;
        do {
            assertTrue(System.nanoTime() < deadline, "new requests must be refused");
            status = send("GET", "/health", null).get(5, TimeUnit.SECONDS).statusCode();
        } while (status != 503);
        assertFalse(stopped.isComplete(), "must wait for the running deposit");
        assertFalse(deposit.isDone());

        locker.rollback();

        assertEquals(201, deposit.get(5, TimeUnit.SECONDS).statusCode());
        await(stopped, 10);
        assertEquals(1, TestDb.queryLong("SELECT count(*) FROM wallets WHERE balance = 500"));
    }

    @Test
    void aStuckRequestCannotHoldTheStopForeverAndLeavesNothingBehind() throws Exception {
        start(300);
        CompletableFuture<HttpResponse<String>> deposit = depositOnALockedWallet();

        await(vertx.close(), 10);
        locker.rollback();
        // however it ended, its transaction is over before the tables are checked
        deposit.handle((response, failure) -> null).get(10, TimeUnit.SECONDS);
        assertEquals(0, TestDb.queryLong("SELECT count(*) FROM pg_locks l JOIN pg_class c "
                + "ON c.oid = l.relation WHERE c.relname = 'wallets'"), "still running");

        assertEquals(0, TestDb.queryLong("SELECT count(*) FROM ledger_entries"));
        assertEquals(0, TestDb.queryLong("SELECT count(*) FROM idempotency_keys"));
        assertEquals(1, TestDb.queryLong("SELECT count(*) FROM wallets WHERE balance = 0"));
    }

    private void start(int shutdownTimeoutMs) throws Exception {
        AppConfig config = AppConfig.from(Map.of("HTTP_PORT", String.valueOf(PORT),
                "SHUTDOWN_TIMEOUT_MS", String.valueOf(shutdownTimeoutMs)));
        await(vertx.deployVerticle(new MainVerticle(config)), 30);
    }

    private static void await(Future<?> future, int seconds) throws Exception {
        future.toCompletionStage().toCompletableFuture().get(seconds, TimeUnit.SECONDS);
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
