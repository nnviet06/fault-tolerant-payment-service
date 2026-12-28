package com.nnviet.payment.torture.scenarios;

import com.fasterxml.jackson.databind.node.ObjectNode;
import com.nnviet.payment.testsupport.Json;
import com.nnviet.payment.torture.ServiceProcess;
import com.nnviet.payment.torture.TortureHarness;
import com.nnviet.payment.torture.TortureKafka;
import com.nnviet.payment.torture.TortureReport;
import org.junit.jupiter.api.Test;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Supplier;

import static com.nnviet.payment.torture.TortureHarness.check;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Kill -9 after publishing an event but before marking it sent, once per publisher. After restart
 * it is sent again: the duplicate is visible raw, and dedup by event_id leaves exactly one.
 */
class KillAfterPublishTortureIT {

    private static final int PORT = 8186;

    @Test
    void killAfterPublishBeforeMarkOnFile() throws Exception {
        TortureHarness.requireInfrastructure();
        Path sink = TortureHarness.sinkFile("kill-after-publish.jsonl");
        Files.createDirectories(sink.getParent());
        Files.deleteIfExists(sink);
        run("file", Map.of("PUBLISHER", "file", "EVENT_SINK_PATH", sink.toString()),
                () -> TortureHarness.readSink(sink));
    }

    @Test
    void killAfterPublishBeforeMarkOnKafka() throws Exception {
        TortureHarness.requireInfrastructure();
        TortureKafka.require();
        String topic = TortureKafka.createTopic("kill-after-publish");
        run("kafka", Map.of("PUBLISHER", "kafka", "KAFKA_TOPIC", topic),
                () -> TortureKafka.readAll(topic));
    }

    private static void run(String publisher, Map<String, String> publisherEnv,
                            Supplier<List<ObjectNode>> readEvents) {
        List<String> failures = new ArrayList<>();
        LinkedHashMap<String, String> metrics = new LinkedHashMap<>();
        try {
            // phase 1: relay armed to halt between publish and mark
            Map<String, String> armedEnv = new HashMap<>(publisherEnv);
            armedEnv.putAll(Map.of(
                    "CHAOS_HALT_AT", "relay-after-publish-before-mark",
                    "RELAY_INTERVAL_MS", "200",
                    // this process writes the lease, so its lease decides when the restart may retry
                    "RELAY_PUBLISH_TIMEOUT_MS", "4000",
                    "RELAY_LEASE_MS", "5000"));
            try (ServiceProcess armed = ServiceProcess.start(PORT, armedEnv)) {
                armed.awaitHealthy(Duration.ofSeconds(30));
                String wallet = TortureHarness.createWallet(PORT, "dup-victim");
                TortureHarness.HttpResult deposit =
                        TortureHarness.deposit(PORT, wallet, 3_000, "kill-publish-1");
                check(failures, deposit.status() == 201,
                        "the deposit itself must succeed, got " + deposit.status());
                boolean died = armed.awaitDeath(Duration.ofSeconds(15));
                metrics.put("process halted in relay window", String.valueOf(died));
                check(failures, died, "the relay must reach the chaos point and halt");
            }

            int publishedBeforeCrash = readEvents.get().size();
            long pendingAfterCrash = TortureHarness.queryLong(
                    "SELECT count(*) FROM outbox WHERE published_at IS NULL");
            metrics.put("events published before crash", String.valueOf(publishedBeforeCrash));
            metrics.put("outbox still pending after crash (never marked)",
                    String.valueOf(pendingAfterCrash));
            check(failures, publishedBeforeCrash == 1,
                    "exactly one publish must precede the crash, got " + publishedBeforeCrash);
            check(failures, pendingAfterCrash == 1,
                    "the event must stay unsent after the crash");

            // phase 2: clean restart - the same event goes out again
            Map<String, String> restartEnv = new HashMap<>(publisherEnv);
            restartEnv.put("RELAY_INTERVAL_MS", "200");
            try (ServiceProcess restarted = ServiceProcess.start(PORT, restartEnv)) {
                restarted.awaitHealthy(Duration.ofSeconds(30));
                boolean republished = TortureHarness.awaitTrue(Duration.ofSeconds(20),
                        () -> TortureHarness.queryLong(
                                "SELECT count(*) FROM outbox WHERE published_at IS NULL") == 0);
                check(failures, republished,
                        "the pending event must be republished and marked after restart");

                List<ObjectNode> events = readEvents.get();
                long distinctEventIds = events.stream()
                        .map(e -> Json.text(e, "eventId")).distinct().count();
                long ledgerEntries = TortureHarness.queryLong(
                        "SELECT count(*) FROM ledger_entries");
                metrics.put("raw events published (at-least-once, duplicates expected)",
                        String.valueOf(events.size()));
                metrics.put("distinct event ids (consumer view after dedup)",
                        String.valueOf(distinctEventIds));
                metrics.put("ledger entries (money applied once)",
                        String.valueOf(ledgerEntries));
                check(failures, events.size() >= 2,
                        "the duplicate must be observable raw, got " + events.size());
                check(failures, distinctEventIds == 1,
                        "dedup by event_id must yield 1, got " + distinctEventIds);
                check(failures, ledgerEntries == 1, "money must have moved exactly once");
            }
        } catch (Exception e) {
            e.printStackTrace();
            failures.add("scenario error: " + e);
        } finally {
            TortureReport.record(new TortureReport.Scenario(
                    "kill-after-publish-before-mark (" + publisher + ")",
                    "crash dual-write: process death between event publish and mark-as-sent",
                    "at-least-once relay (unmarked rows republish) + consumer dedup on event_id",
                    "PUBLISHER=" + publisher + "; CHAOS_HALT_AT=relay-after-publish-before-mark; "
                            + "deposit of 3000; hard kill mid-relay; clean restart",
                    failures.isEmpty(), metrics, String.join("; ", failures)));
        }
        assertTrue(failures.isEmpty(), String.join("; ", failures));
    }
}
