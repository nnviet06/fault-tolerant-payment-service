package com.nnviet.payment.upgrade;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.nnviet.payment.testsupport.Json;
import com.nnviet.payment.testsupport.TestDb;
import com.nnviet.payment.torture.ServiceProcess;
import com.nnviet.payment.torture.TortureHarness;
import com.nnviet.payment.torture.TortureHarness.HttpResult;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.InputStream;
import java.io.OutputStream;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.Statement;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Runs the jar on data the v1.0.0 jar wrote (src/test/resources/v1.0.0-data). Old responses and
 * events must come out byte for byte the same. Has its own database, so no other test sees the data.
 */
class V1DataIT {

    private static final int PORT = 8195;
    private static final String DATABASE = "payment_v1_data";
    // the active hold in the data is overdue; a sweep during a test would change the result
    private static final String NEVER_MS = "2000000000";

    private static String tables;
    private static List<String> events;
    private static ObjectNode recorded;

    /** Runs before anything can be skipped, so a missing file always fails. */
    @BeforeAll
    static void readData() throws Exception {
        tables = read("postgres.sql");
        events = read("events.jsonl").lines().toList();
        recorded = Json.parse(read("recorded.json"));
    }

    @BeforeEach
    void loadTables() throws Exception {
        Assumptions.assumeTrue(TestDb.available(), TestDb.SKIP_MESSAGE);
        dropDatabase();
        try (Connection conn = TestDb.open(); Statement stmt = conn.createStatement()) {
            stmt.execute("CREATE DATABASE " + DATABASE);
        }
        try (Connection conn = TestDb.open(DATABASE); Statement stmt = conn.createStatement()) {
            stmt.execute(tables);
        }
        forgetCachedResponses();
    }

    @AfterEach
    void cleanUp() throws Exception {
        if (TestDb.available()) {
            dropDatabase();
            forgetCachedResponses();
        }
    }

    @Test
    void theLedgerIsValidAndCanGrow() throws Exception {
        try (ServiceProcess ignored = start(Map.of())) {
            for (JsonNode read : Json.array(recorded, "reads")) {
                String path = Json.text(read, "path");
                assertEquals(Json.text(read, "response"), TortureHarness.get(PORT, path).body(), path);
            }
            String wallet = Json.text(
                    Json.parse(Json.text(money().get(0), "body")), "walletId");
            assertEquals(201, TortureHarness.deposit(PORT, wallet, 50, "v2-deposit").status());
            assertEquals(200, TortureHarness.post(PORT, "/holds/"
                    + Json.text(recorded, "activeHold") + "/rollback", null, "v2-rollback").status());

            ObjectNode verified = TortureHarness.get(PORT, "/ledger/verify").json();
            assertTrue(Json.bool(verified, "valid"), verified::toString);
            assertEquals(7, Json.number(verified, "checkedCount"));
        }
    }

    @Test
    void repeatedRequestsReplayFromPostgres() throws Exception {
        try (ServiceProcess ignored = start(Map.of())) {
            assertReplays("replayFromPostgres");
        }
    }

    /** Postgres returns most bodies with another field order, so equal text proves Redis answered. */
    @Test
    void repeatedRequestsReplayFromRedis() throws Exception {
        for (JsonNode request : money()) {
            redis("SET", "idem:" + Json.text(request, "key"), Json.text(request, "redisValue"));
        }
        try (ServiceProcess ignored = start(Map.of())) {
            assertReplays("replayFromRedis");
        }
    }

    @Test
    void unsentEventsArePublishedUnchanged() throws Exception {
        Path sink = TortureHarness.sinkFile("v1-data.jsonl");
        Files.deleteIfExists(sink);
        try (ServiceProcess ignored = start(Map.of("RELAY_INTERVAL_MS", "100",
                "PUBLISHER", "file", "EVENT_SINK_PATH", sink.toString()))) {
            TortureHarness.awaitTrue(Duration.ofSeconds(20),
                    () -> TortureHarness.readSink(sink).size() >= events.size());
        }
        assertEquals(events, Files.readAllLines(sink, StandardCharsets.UTF_8));
    }

    private static void assertReplays(String expectedField) throws Exception {
        for (JsonNode request : money()) {
            String key = Json.text(request, "key");
            ObjectNode body = request.get("body").isNull()
                    ? null : Json.parse(Json.text(request, "body"));
            HttpResult result = TortureHarness.post(PORT, Json.text(request, "path"), body, key);
            assertEquals(Json.text(request, expectedField), result.body(), key);
            assertEquals(Json.number(request, "status"), result.status(), key);
            assertEquals("true", result.replayHeader(), key);
        }
    }

    private static ServiceProcess start(Map<String, String> settings) throws Exception {
        Map<String, String> env = new HashMap<>(Map.of("DB_NAME", DATABASE,
                "SWEEP_INTERVAL_MS", NEVER_MS, "RELAY_INTERVAL_MS", NEVER_MS));
        env.putAll(settings);
        ServiceProcess service = ServiceProcess.start(PORT, env);
        try {
            service.awaitHealthy(Duration.ofSeconds(30));
            // the first Redis connection may be slow; until it is up, Postgres answers instead
            assertTrue(TortureHarness.awaitTrue(Duration.ofSeconds(10), V1DataIT::redisIsUp),
                    "the service cannot reach Redis");
            return service;
        } catch (Throwable e) {
            service.close();
            throw e;
        }
    }

    private static boolean redisIsUp() {
        try {
            return "UP".equals(Json.text(TortureHarness.get(PORT, "/health").json(), "redis"));
        } catch (Exception e) {
            return false;
        }
    }

    private static ArrayNode money() {
        return Json.array(recorded, "money");
    }

    private static String read(String file) throws Exception {
        String resource = "/v1.0.0-data/" + file;
        try (InputStream in = V1DataIT.class.getResourceAsStream(resource)) {
            assertNotNull(in, resource + " is missing");
            return new String(in.readAllBytes(), StandardCharsets.UTF_8);
        }
    }

    private static void dropDatabase() throws Exception {
        try (Connection conn = TestDb.open(); Statement stmt = conn.createStatement()) {
            stmt.execute("DROP DATABASE IF EXISTS " + DATABASE + " WITH (FORCE)");
        }
    }

    private static void forgetCachedResponses() throws Exception {
        for (JsonNode request : money()) {
            redis("DEL", "idem:" + Json.text(request, "key"));
        }
        redis("DEL", "idem:v2-deposit", "idem:v2-rollback");
    }

    private static void redis(String... command) throws Exception {
        StringBuilder request = new StringBuilder("*" + command.length + "\r\n");
        for (String part : command) {
            request.append('$').append(part.getBytes(StandardCharsets.UTF_8).length)
                    .append("\r\n").append(part).append("\r\n");
        }
        try (Socket socket = new Socket("localhost", 6379)) {
            socket.setSoTimeout(5_000);
            OutputStream out = socket.getOutputStream();
            out.write(request.toString().getBytes(StandardCharsets.UTF_8));
            out.flush();
            int reply = socket.getInputStream().read();
            assertTrue(reply == '+' || reply == ':', "Redis refused " + command[0]);
        }
    }
}
