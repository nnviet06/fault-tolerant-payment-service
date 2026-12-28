package com.nnviet.payment;

import com.nnviet.payment.config.AppConfig;
import com.nnviet.payment.testsupport.Json;
import com.nnviet.payment.testsupport.TestDb;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.context.ConfigurableApplicationContext;

import java.net.Socket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Requests that Tomcat or Spring would by default answer differently from 1.x. */
class HttpEdgeCasesTest {

    private static final int PORT = 8193;
    private static final HttpClient HTTP = HttpClient.newHttpClient();
    private static ConfigurableApplicationContext service;

    @BeforeAll
    static void start() throws Exception {
        Assumptions.assumeTrue(TestDb.available(), TestDb.SKIP_MESSAGE);
        TestDb.ensureSchema();
        TestDb.truncateAll();
        service = Main.start(AppConfig.from(Map.of("HTTP_PORT", String.valueOf(PORT))));
    }

    @AfterAll
    static void stop() {
        if (service != null) {
            service.close();
        }
    }

    @Test
    void aBodyOverTenMegabytesIsRefused() throws Exception {
        int limit = 10 * 1024 * 1024;

        // one byte apart: read in full and found invalid, then too large
        assertEquals(400, send("POST", "/deposits", " ".repeat(limit)).statusCode());
        HttpResponse<String> tooLarge = send("POST", "/deposits", " ".repeat(limit + 1));

        assertEquals(413, tooLarge.statusCode());
        assertTrue(tooLarge.body().contains("\"HTTP_413\""), tooLarge.body());
    }

    @Test
    void queryParameterNamesIgnoreCase() throws Exception {
        deposit(createWallet());
        String other = createWallet();
        deposit(other);

        String body = send("GET", "/ledger/entries?walletid=" + other + "&LIMIT=5", null).body();

        assertEquals(1, Json.array(Json.parse(body), "entries").size(), "only its own entry");
    }

    @Test
    void aMalformedQueryIsTheClientsMistake() throws Exception {
        try (Socket client = new Socket("localhost", PORT)) {
            client.getOutputStream().write(("GET /ledger/entries?limit=%ff HTTP/1.1\r\n"
                    + "Host: localhost\r\n\r\n").getBytes(StandardCharsets.US_ASCII));
            String status = new String(client.getInputStream().readNBytes(12),
                    StandardCharsets.US_ASCII);
            assertEquals("HTTP/1.1 400", status);
        }
    }

    @Test
    void headOnAPostPathChangesNothing() throws Exception {
        String wallet = createWallet();
        deposit(wallet);
        String rows = "SELECT (SELECT count(*) FROM wallets) + (SELECT count(*) FROM holds)"
                + " + (SELECT count(*) FROM ledger_entries) + (SELECT count(*) FROM outbox)"
                + " + (SELECT count(*) FROM idempotency_keys)";
        long before = TestDb.queryLong(rows);
        String body = "{\"walletId\":\"" + wallet + "\",\"amount\":100,\"ttlSeconds\":600,"
                + "\"ownerName\":\"head\"}";

        for (String path : new String[]{"/wallets", "/deposits", "/withdrawals", "/transfers",
                "/holds", "/holds/" + UUID.randomUUID() + "/commit",
                "/holds/" + UUID.randomUUID() + "/rollback"}) {
            assertEquals(405, send("HEAD", path, body).statusCode(), path);
        }

        assertEquals(before, TestDb.queryLong(rows));
    }

    @Test
    void extraSlashesAreIgnored() throws Exception {
        String wallet = createWallet();
        for (String path : new String[]{"//wallets/" + wallet, "/wallets//" + wallet,
                "/wallets/" + wallet + "/", "/wallets/" + wallet + "//"}) {
            assertEquals(200, send("GET", path, null).statusCode(), path);
        }
        assertEquals(404, send("GET", "//", null).statusCode());
    }

    @Test
    void aWrongMethodNamesTheAllowedOne() throws Exception {
        HttpResponse<String> response = send("GET", "/deposits", null);

        assertEquals(405, response.statusCode());
        assertEquals("POST", response.headers().firstValue("Allow").orElse(null));
    }

    @Test
    void aRollbackWaitsForItsWholeBody() throws Exception {
        String wallet = createWallet();
        deposit(wallet);
        String hold = Json.text(Json.object(Json.parse(send("POST", "/holds", "{\"walletId\":\""
                + wallet + "\",\"amount\":100,\"ttlSeconds\":600}").body()), "hold"), "id");

        try (Socket client = new Socket("localhost", PORT)) {
            client.getOutputStream().write(("POST /holds/" + hold + "/rollback HTTP/1.1\r\n"
                    + "Host: localhost\r\nIdempotency-Key: half-sent\r\nContent-Length: 10\r\n\r\n{")
                    .getBytes(StandardCharsets.US_ASCII));
            Thread.sleep(500);
            assertTrue(isActive(hold), "must not run yet");
        }
        Thread.sleep(500);
        assertTrue(isActive(hold), "must not run once the client is gone");
    }

    private static boolean isActive(String hold) throws Exception {
        return TestDb.queryLong("SELECT count(*) FROM holds WHERE id = '" + hold
                + "' AND status = 'ACTIVE'") == 1;
    }

    private static String createWallet() throws Exception {
        return Json.text(Json.parse(
                send("POST", "/wallets", "{\"ownerName\":\"edge\"}").body()), "id");
    }

    private static void deposit(String wallet) throws Exception {
        assertEquals(201, send("POST", "/deposits",
                "{\"walletId\":\"" + wallet + "\",\"amount\":500}").statusCode());
    }

    private static HttpResponse<String> send(String method, String path, String body)
            throws Exception {
        return HTTP.send(HttpRequest.newBuilder(URI.create("http://localhost:" + PORT + path))
                .header("Idempotency-Key", "edge-" + UUID.randomUUID())
                .method(method, body == null ? HttpRequest.BodyPublishers.noBody()
                        : HttpRequest.BodyPublishers.ofString(body))
                .build(), HttpResponse.BodyHandlers.ofString());
    }
}
