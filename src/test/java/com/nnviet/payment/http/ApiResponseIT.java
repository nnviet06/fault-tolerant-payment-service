package com.nnviet.payment.http;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.nnviet.payment.testsupport.Json;
import com.nnviet.payment.testsupport.TestDb;
import com.nnviet.payment.torture.ServiceProcess;
import com.nnviet.payment.torture.TortureHarness;
import org.junit.jupiter.api.Test;

import java.io.InputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Sends the same requests to the real jar and compares status, headers and body with
 * api-responses.json, recorded from the v1.0.0 jar. Runs with mvn -Ptorture verify.
 *
 * The test never writes the recorded file. What it received goes to
 * target/api-responses-actual.json; an intended change is copied over by hand.
 * -Dtorture.jar=path runs it against another jar.
 */
class ApiResponseIT {

    private static final int PORT = 8194;
    private static final String RECORDED = "/api-responses.json";
    private static final String JSON = "application/json";
    private static final String UNKNOWN_ID = "00000000-0000-4000-8000-000000000000";

    private static final HttpClient HTTP = HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(5)).build();

    private final ResponseNormalizer normalizer = new ResponseNormalizer();
    private final ArrayNode actual = Json.array();
    private String alice;
    private String bob;

    @Test
    void responsesMatchTheRecordedOnes() throws Exception {
        TortureHarness.requireInfrastructure();
        normalizer.name(UNKNOWN_ID, "unknown");
        try (ServiceProcess service = ServiceProcess.start(PORT, Map.of())) {
            service.awaitHealthy(Duration.ofSeconds(30));
            moneyFlows();
            invalidBodies();
            invalidMoneyRequests();
            refusedOperations();
            invalidReads();
            brokenChain();
        }
        writeActual();
        List<String> differences = compare(readRecorded(), actual);
        assertTrue(differences.isEmpty(), () -> differences.size()
                + " response(s) differ from " + RECORDED + ":\n" + String.join("\n", differences));
    }

    // ---------- requests ----------

    private void moneyFlows() throws Exception {
        get("health", "/health");
        alice = createWallet("create wallet", "alice", "alice");
        bob = createWallet("create wallet, non-ASCII name", "bob", "Bảo Đặng");
        get("get empty wallet", "/wallets/" + alice);

        post("deposit", "/deposits", "deposit-1", amountTo(alice, "10000"));
        post("deposit, same key again", "/deposits", "deposit-1", amountTo(alice, "10000"));
        post("deposit, same key, fields reordered", "/deposits", "deposit-1",
                "{\"amount\":10000,\"walletId\":\"" + alice + "\"}");
        post("deposit above 32 bits", "/deposits", "deposit-2", amountTo(bob, "5000000000"));
        post("deposit with an extra field", "/deposits", "deposit-3",
                "{\"walletId\":\"" + alice + "\",\"amount\":1,\"note\":\"ignored\"}");
        post("withdraw", "/withdrawals", "withdraw-1", amountTo(alice, "1000"));
        post("withdraw, same key again", "/withdrawals", "withdraw-1", amountTo(alice, "1000"));
        post("transfer", "/transfers", "transfer-1", transfer(alice, bob, "2500"));
        post("transfer, same key again", "/transfers", "transfer-1", transfer(alice, bob, "2500"));

        String toCommit = createHold("hold", "hold-1", 3000);
        post("hold, same key again", "/holds", "hold-1", hold(alice, "3000", "600"));
        get("get wallet with held money", "/wallets/" + alice);
        post("commit hold to its own wallet", "/holds/" + toCommit + "/commit", "commit-0",
                destination(alice));
        post("commit hold", "/holds/" + toCommit + "/commit", "commit-1", destination(bob));
        post("commit hold, same key again", "/holds/" + toCommit + "/commit", "commit-1",
                destination(bob));
        post("commit a committed hold", "/holds/" + toCommit + "/commit", "commit-2",
                destination(bob));

        String toRollBack = createHold("second hold", "hold-2", 500);
        post("roll back hold", "/holds/" + toRollBack + "/rollback", "rollback-1", null);
        post("roll back hold, same key again", "/holds/" + toRollBack + "/rollback",
                "rollback-1", null);
        post("roll back a rolled back hold", "/holds/" + toRollBack + "/rollback",
                "rollback-2", null);

        get("list entries", "/ledger/entries");
        get("list entries of a wallet", "/ledger/entries?walletId=" + alice + "&limit=2");
        get("list entries of an unknown wallet", "/ledger/entries?walletId=" + UNKNOWN_ID);
        get("verify a valid chain", "/ledger/verify");
    }

    private void invalidBodies() throws Exception {
        post("wallet, malformed JSON", "/wallets", null, "{\"ownerName\":");
        post("wallet, no body", "/wallets", null, null);
        post("wallet, body is an array", "/wallets", null, "[]");
        post("wallet, body is a string", "/wallets", null, "\"alice\"");
        post("wallet, no owner name", "/wallets", null, "{}");
        post("wallet, blank owner name", "/wallets", null, "{\"ownerName\":\"  \"}");
        post("wallet, owner name is a number", "/wallets", null, "{\"ownerName\":42}");
        send("wallet, no Content-Type", "POST", "/wallets", null, null, "{\"ownerName\":\"carol\"}");
        send("wallet, Content-Type is text", "POST", "/wallets", null, "text/plain",
                "{\"ownerName\":\"dave\"}");
        post("deposit, malformed JSON", "/deposits", "bad-1", "{\"walletId\":");
        post("deposit, no body", "/deposits", "bad-2", null);
    }

    private void invalidMoneyRequests() throws Exception {
        post("deposit, no Idempotency-Key", "/deposits", null, amountTo(alice, "100"));
        post("deposit, blank Idempotency-Key", "/deposits", " ", amountTo(alice, "100"));
        post("deposit, key used with other data", "/deposits", "deposit-1", amountTo(alice, "99"));
        post("roll back, no Idempotency-Key", "/holds/" + UNKNOWN_ID + "/rollback", null, null);

        post("deposit, no wallet id", "/deposits", "bad-3", "{\"amount\":100}");
        post("deposit, wallet id is not a UUID", "/deposits", "bad-4", amountTo("abc", "100"));
        post("deposit, wallet id is a number", "/deposits", "bad-5",
                "{\"walletId\":7,\"amount\":100}");
        post("deposit, no amount", "/deposits", "bad-6", "{\"walletId\":\"" + alice + "\"}");
        for (String amount : List.of("0", "-5", "10.5", "10.0", "1e3", "\"100\"", "true", "null",
                "99999999999999999999")) {
            post("deposit, amount " + amount, "/deposits", "bad-amount-" + amount.replace("\"", "'"),
                    amountTo(alice, amount));
        }
        for (String ttl : List.of("0", "86401", "1.5", "\"60\"", "5000000000")) {
            post("hold, ttl " + ttl, "/holds", "bad-ttl-" + ttl.replace("\"", "'"),
                    hold(alice, "10", ttl));
        }
        post("hold, no ttl", "/holds", "bad-7", amountTo(alice, "10"));
        post("commit, hold id is not a UUID", "/holds/abc/commit", "bad-8", destination(bob));
        post("commit, no destination", "/holds/" + UNKNOWN_ID + "/commit", "bad-9", "{}");
        post("transfer, no destination", "/transfers", "bad-10",
                "{\"fromWalletId\":\"" + alice + "\",\"amount\":10}");
    }

    private void refusedOperations() throws Exception {
        post("withdraw too much", "/withdrawals", "refused-1", amountTo(alice, "1000000"));
        post("transfer too much", "/transfers", "refused-2", transfer(alice, bob, "1000000"));
        post("hold too much", "/holds", "refused-3", hold(alice, "1000000", "60"));
        post("deposit past the maximum balance", "/deposits", "refused-4",
                amountTo(alice, String.valueOf(Long.MAX_VALUE)));
        post("transfer to the same wallet", "/transfers", "refused-5", transfer(alice, alice, "10"));
        post("transfer to an unknown wallet", "/transfers", "refused-6",
                transfer(alice, UNKNOWN_ID, "10"));
        post("deposit to an unknown wallet", "/deposits", "refused-7", amountTo(UNKNOWN_ID, "10"));
        post("commit an unknown hold", "/holds/" + UNKNOWN_ID + "/commit", "refused-8",
                destination(bob));
        post("roll back an unknown hold", "/holds/" + UNKNOWN_ID + "/rollback", "refused-9", null);
        get("wallet after refused operations", "/wallets/" + alice);
    }

    private void invalidReads() throws Exception {
        get("get an unknown wallet", "/wallets/" + UNKNOWN_ID);
        get("get a wallet, id is not a UUID", "/wallets/abc");
        get("list entries, limit 0", "/ledger/entries?limit=0");
        get("list entries, limit 501", "/ledger/entries?limit=501");
        get("list entries, limit is not a number", "/ledger/entries?limit=abc");
        get("list entries, wallet id is not a UUID", "/ledger/entries?walletId=abc");
        get("unknown path", "/nothing-here");
        get("wrong method", "/deposits");
        get("trailing slash", "/ledger/verify/");
    }

    /** One wallet in an empty database, so the reported counts do not depend on wallet order. */
    private void brokenChain() throws Exception {
        TestDb.truncateAll();
        String wallet = createWallet("wallet to tamper with", "erin", "erin");
        post("deposit to tamper with", "/deposits", "tamper-1", amountTo(wallet, "700"));
        TortureHarness.executeSql("UPDATE ledger_entries SET amount = 999");
        get("verify a broken chain", "/ledger/verify");
    }

    private String createWallet(String name, String idName, String ownerName) throws Exception {
        String body = send(name, "POST", "/wallets", null, JSON,
                Json.object().put("ownerName", ownerName).toString(), "id", idName);
        return Json.text(Json.parse(body), "id");
    }

    private String createHold(String name, String key, long amount) throws Exception {
        String body = send(name, "POST", "/holds", key, JSON,
                hold(alice, String.valueOf(amount), "600"), "hold", key);
        return Json.text(Json.object(Json.parse(body), "hold"), "id");
    }

    private static String amountTo(String walletId, String amount) {
        return "{\"walletId\":\"" + walletId + "\",\"amount\":" + amount + "}";
    }

    private static String transfer(String from, String to, String amount) {
        return "{\"fromWalletId\":\"" + from + "\",\"toWalletId\":\"" + to
                + "\",\"amount\":" + amount + "}";
    }

    private static String hold(String walletId, String amount, String ttlSeconds) {
        return "{\"walletId\":\"" + walletId + "\",\"amount\":" + amount
                + ",\"ttlSeconds\":" + ttlSeconds + "}";
    }

    private static String destination(String walletId) {
        return "{\"destinationWalletId\":\"" + walletId + "\"}";
    }

    // ---------- sending ----------

    private void get(String name, String path) throws Exception {
        send(name, "GET", path, null, null, null);
    }

    private void post(String name, String path, String key, String body) throws Exception {
        send(name, "POST", path, key, JSON, body);
    }

    private void send(String name, String method, String path, String key, String contentType,
                      String body) throws Exception {
        send(name, method, path, key, contentType, body, null, null);
    }

    /** Records the response; if it creates something, its id is shown as idName from then on. */
    private String send(String name, String method, String path, String key, String contentType,
                        String body, String idField, String idName) throws Exception {
        HttpRequest.Builder request = HttpRequest.newBuilder(
                        URI.create("http://localhost:" + PORT + path))
                .timeout(Duration.ofSeconds(30))
                .method(method, body == null
                        ? HttpRequest.BodyPublishers.noBody()
                        : HttpRequest.BodyPublishers.ofString(body, StandardCharsets.UTF_8));
        if (key != null) {
            request.header("Idempotency-Key", key);
        }
        if (contentType != null) {
            request.header("Content-Type", contentType);
        }
        HttpResponse<String> response = HTTP.send(request.build(),
                HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
        if (idField != null) {
            normalizer.name(createdId(response.body(), idField), idName);
        }
        actual.add(Json.object()
                .put("case", name)
                .put("request", method + " " + normalizer.text(path))
                .put("status", response.statusCode())
                .put("contentType", response.headers().firstValue("Content-Type").orElse(null))
                .put("replay", response.headers().firstValue("X-Idempotent-Replay").orElse(null))
                .set("body", normalizer.body(response.body())));
        return response.body();
    }

    private static String createdId(String body, String idField) {
        ObjectNode json = Json.parse(body);
        return Json.text("id".equals(idField) ? json : Json.object(json, idField), "id");
    }

    // ---------- comparing ----------

    private static ArrayNode readRecorded() throws Exception {
        try (InputStream in = ApiResponseIT.class.getResourceAsStream(RECORDED)) {
            assertNotNull(in, RECORDED + " is missing; responses received are in " + actualFile());
            return Json.array(Json.parse(
                    new String(in.readAllBytes(), StandardCharsets.UTF_8)), "responses");
        }
    }

    private void writeActual() throws Exception {
        Files.createDirectories(actualFile().getParent());
        Files.writeString(actualFile(), Json.object().set("responses", actual).toPrettyString());
    }

    // absolute path from the pom; relative fallback for IDE runs
    private static Path actualFile() {
        return Path.of(System.getProperty("api.responses.actual",
                "target/api-responses-actual.json"));
    }

    private static List<String> compare(ArrayNode expected, ArrayNode actual) {
        Map<String, String> want = byCase(expected);
        Map<String, String> got = byCase(actual);
        List<String> differences = new ArrayList<>();
        want.forEach((name, response) -> {
            String other = got.get(name);
            if (!response.equals(other)) {
                differences.add("[" + name + "]\n  expected " + response + "\n  actual   " + other);
            }
        });
        got.forEach((name, response) -> {
            if (!want.containsKey(name)) {
                differences.add("[" + name + "] is not in the recorded file: " + response);
            }
        });
        return differences;
    }

    private static Map<String, String> byCase(ArrayNode responses) {
        Map<String, String> byCase = new TreeMap<>();
        for (JsonNode response : responses) {
            String previous = byCase.put(Json.text(response, "case"),
                    ResponseNormalizer.canonical(withPlainContentType(response)));
            assertTrue(previous == null, "case used twice: " + Json.text(response, "case"));
        }
        return byCase;
    }

    /** Tomcat drops the space after ";" in Content-Type; both spellings mean the same. */
    private static JsonNode withPlainContentType(JsonNode response) {
        ObjectNode result = response.deepCopy();
        if (result.path("contentType").isTextual()) {
            result.put("contentType", Json.text(result, "contentType").replace("; ", ";"));
        }
        return result;
    }
}
