package com.nnviet.payment.torture.scenarios;

import com.fasterxml.jackson.databind.node.ObjectNode;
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

import static com.nnviet.payment.torture.TortureHarness.check;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The publisher fails the first 3 tries. The event must still go out once,
 * and every try must be counted, failed ones included.
 */
class FailingPublisherTortureIT {

    private static final int PORT = 8191;
    private static final int FAILURES = 3;

    @Test
    void failedTriesAreCounted() throws Exception {
        TortureHarness.requireInfrastructure();
        List<String> failures = new ArrayList<>();
        LinkedHashMap<String, String> metrics = new LinkedHashMap<>();
        Path sink = TortureHarness.sinkFile("failing-publisher.jsonl");
        Files.createDirectories(sink.getParent());
        Files.deleteIfExists(sink);
        try (ServiceProcess service = ServiceProcess.start(PORT, Map.of(
                "PUBLISHER", "file",
                "EVENT_SINK_PATH", sink.toString(),
                "PUBLISHER_FAULT", "fail-first:" + FAILURES,
                "RELAY_INTERVAL_MS", "200",
                "RELAY_RETRY_BASE_MS", "100",
                "RELAY_RETRY_MAX_MS", "200"))) {
            service.awaitHealthy(Duration.ofSeconds(30));
            String wallet = TortureHarness.createWallet(PORT, "fail-victim");
            check(failures, TortureHarness.deposit(PORT, wallet, 2_000, "fail-1").status() == 201,
                    "the deposit must succeed");

            boolean published = TortureHarness.awaitTrue(Duration.ofSeconds(15),
                    () -> TortureHarness.queryLong(
                            "SELECT count(*) FROM outbox WHERE published_at IS NULL") == 0);
            List<ObjectNode> events = TortureHarness.readSink(sink);
            long attempts = TortureHarness.queryLong(
                    "SELECT attempts FROM outbox ORDER BY id LIMIT 1");
            metrics.put("event published after the failures", String.valueOf(published));
            metrics.put("events in sink", String.valueOf(events.size()));
            metrics.put("attempts recorded", String.valueOf(attempts));
            check(failures, published, "the event must be published once the publisher recovers");
            check(failures, events.size() == 1,
                    "failed tries must not reach the sink, got " + events.size() + " events");
            check(failures, attempts == FAILURES + 1,
                    "every try must be counted (" + (FAILURES + 1) + "), got " + attempts);
        } catch (Exception e) {
            e.printStackTrace();
            failures.add("scenario error: " + e);
        } finally {
            TortureReport.record(new TortureReport.Scenario(
                    "failing-publisher",
                    "failed publishes roll their attempt count back, so failures leave no trace",
                    "each try is counted in its own committed update before publishing",
                    "PUBLISHER_FAULT=fail-first:" + FAILURES + "; 1 deposit",
                    failures.isEmpty(), metrics, String.join("; ", failures)));
        }
        assertTrue(failures.isEmpty(), String.join("; ", failures));
    }
}
