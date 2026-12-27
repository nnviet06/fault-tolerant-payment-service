package com.nnviet.payment.torture.scenarios;

import com.fasterxml.jackson.databind.node.ObjectNode;
import com.nnviet.payment.testsupport.Json;
import com.nnviet.payment.torture.ServiceProcess;
import com.nnviet.payment.torture.TortureHarness;
import com.nnviet.payment.torture.TortureReport;
import org.junit.jupiter.api.Test;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static com.nnviet.payment.torture.TortureHarness.check;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The publisher never answers the first event. The relay must hold no transaction meanwhile,
 * keep publishing the events behind it, and still deliver the hung event on a later try.
 */
class HangingPublisherTortureIT {

    private static final int PORT = 8190;
    private static final int LATER_DEPOSITS = 5;

    @Test
    void hangingPublisherDoesNotStallTheOutbox() throws Exception {
        TortureHarness.requireInfrastructure();
        List<String> failures = new ArrayList<>();
        LinkedHashMap<String, String> metrics = new LinkedHashMap<>();
        Path sink = TortureHarness.sinkFile("hanging-publisher.jsonl");
        Files.createDirectories(sink.getParent());
        Files.deleteIfExists(sink);
        try (ServiceProcess service = ServiceProcess.start(PORT, Map.of(
                "PUBLISHER", "file",
                "EVENT_SINK_PATH", sink.toString(),
                "PUBLISHER_FAULT", "hang-first",
                "RELAY_INTERVAL_MS", "200",
                "RELAY_PUBLISH_TIMEOUT_MS", "1000",
                "RELAY_LEASE_MS", "3000",
                "RELAY_RETRY_BASE_MS", "100",
                "RELAY_RETRY_MAX_MS", "200"))) {
            service.awaitHealthy(Duration.ofSeconds(30));
            String wallet = TortureHarness.createWallet(PORT, "hang-victim");

            // event 1: its publish hangs for good
            long hungAt = System.nanoTime();
            check(failures, TortureHarness.deposit(PORT, wallet, 1_000, "hang-1").status() == 201,
                    "the first deposit must succeed");
            for (int i = 0; i < LATER_DEPOSITS; i++) {
                check(failures, TortureHarness.deposit(
                                PORT, wallet, 100, "hang-later-" + i).status() == 201,
                        "later deposit " + i + " must succeed");
            }

            // 3 s into the hang, a transaction held open across the publish has idled > 2 s
            long waitMs = 3_000 - TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - hungAt);
            if (waitMs > 0) {
                TimeUnit.MILLISECONDS.sleep(waitMs);
            }
            long idleInTx = TortureHarness.queryLong(
                    "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() "
                            + "AND state = 'idle in transaction' "
                            + "AND now() - state_change > interval '2 seconds'");
            metrics.put("connections idle in transaction > 2 s during the hang",
                    String.valueOf(idleInTx));
            check(failures, idleInTx == 0,
                    "no transaction may stay open while the publisher hangs, found " + idleInTx);

            boolean drained = TortureHarness.awaitTrue(Duration.ofSeconds(15),
                    () -> TortureHarness.queryLong(
                            "SELECT count(*) FROM outbox WHERE published_at IS NULL") == 0);
            metrics.put("outbox drained within 15 s", String.valueOf(drained));

            String hungEventId = TortureHarness.queryString(
                    "SELECT event_id::text FROM outbox ORDER BY id LIMIT 1");
            List<ObjectNode> events = TortureHarness.readSink(sink);
            long laterPublished = events.stream()
                    .map(e -> Json.text(e, "eventId"))
                    .filter(id -> !id.equals(hungEventId))
                    .distinct().count();
            long hungPublished = TortureHarness.queryLong(
                    "SELECT count(*) FROM outbox WHERE event_id = ?::uuid "
                            + "AND published_at IS NOT NULL", hungEventId);
            long hungAttempts = TortureHarness.queryLong(
                    "SELECT attempts FROM outbox WHERE event_id = ?::uuid", hungEventId);
            metrics.put("later events published", laterPublished + " of " + LATER_DEPOSITS);
            metrics.put("hung event published", String.valueOf(hungPublished == 1));
            metrics.put("hung event attempts", String.valueOf(hungAttempts));
            check(failures, laterPublished == LATER_DEPOSITS,
                    "the events behind the hung one must be published, got " + laterPublished);
            check(failures, hungPublished == 1,
                    "the hung event must be published on a later try");
            check(failures, hungAttempts >= 2,
                    "the hung try and the retry must both be counted, got " + hungAttempts);
        } catch (Exception e) {
            e.printStackTrace();
            failures.add("scenario error: " + e);
        } finally {
            TortureReport.record(new TortureReport.Scenario(
                    "hanging-publisher",
                    "a publisher that never answers stalls the relay and pins a transaction",
                    "claim with a lease, publish outside any transaction, bounded by a timeout",
                    "PUBLISHER_FAULT=hang-first; 1 deposit whose publish hangs, then "
                            + LATER_DEPOSITS + " more",
                    failures.isEmpty(), metrics, String.join("; ", failures)));
        }
        assertTrue(failures.isEmpty(), String.join("; ", failures));
    }
}
