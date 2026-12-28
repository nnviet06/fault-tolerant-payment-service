package com.nnviet.payment.torture.scenarios;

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
 * The first event always fails to publish. The events behind it must flow while it waits
 * between tries, and after the last try it is set aside, kept in the outbox, never tried again.
 */
class PoisonEventTortureIT {

    private static final int PORT = 8192;
    private static final int LATER_DEPOSITS = 5;
    private static final int MAX_ATTEMPTS = 3;
    private static final String POISON_ID = "SELECT event_id::text FROM outbox ORDER BY id LIMIT 1";

    @Test
    void poisonEventIsSetAsideAndTheRestFlows() throws Exception {
        TortureHarness.requireInfrastructure();
        List<String> failures = new ArrayList<>();
        LinkedHashMap<String, String> metrics = new LinkedHashMap<>();
        Path sink = TortureHarness.sinkFile("poison-event.jsonl");
        Files.createDirectories(sink.getParent());
        Files.deleteIfExists(sink);
        // waits between tries (1 s, then 2 s) span several 200 ms ticks
        try (ServiceProcess service = ServiceProcess.start(PORT, Map.of(
                "PUBLISHER", "file",
                "EVENT_SINK_PATH", sink.toString(),
                "PUBLISHER_FAULT", "poison-first",
                "RELAY_INTERVAL_MS", "200",
                "RELAY_MAX_ATTEMPTS", String.valueOf(MAX_ATTEMPTS),
                "RELAY_RETRY_BASE_MS", "1000",
                "RELAY_RETRY_MAX_MS", "2000"))) {
            service.awaitHealthy(Duration.ofSeconds(30));
            String wallet = TortureHarness.createWallet(PORT, "poison-victim");
            check(failures, TortureHarness.deposit(PORT, wallet, 1_000, "poison-1").status() == 201,
                    "the poison deposit must succeed");
            for (int i = 0; i < LATER_DEPOSITS; i++) {
                check(failures, TortureHarness.deposit(
                                PORT, wallet, 100, "poison-later-" + i).status() == 201,
                        "later deposit " + i + " must succeed");
            }
            String poisonId = TortureHarness.queryString(POISON_ID);

            // checkpoint 1: the later events go out while the poison event still waits to retry
            boolean laterFlowed = TortureHarness.awaitTrue(Duration.ofSeconds(10),
                    () -> laterPublished(sink, poisonId) == LATER_DEPOSITS);
            metrics.put("later events published", laterPublished(sink, poisonId) + " of "
                    + LATER_DEPOSITS);
            check(failures, laterFlowed,
                    "the events behind the poison event must be published");
            long attemptsWhenFlowed = attempts(poisonId);
            boolean deadWhenFlowed = isDead(poisonId);
            metrics.put("poison attempts when they were", String.valueOf(attemptsWhenFlowed));
            check(failures, !deadWhenFlowed && attemptsWhenFlowed < MAX_ATTEMPTS,
                    "they must flow before the poison event is set aside, got attempts "
                            + attemptsWhenFlowed + ", set aside " + deadWhenFlowed);

            // checkpoint 2: after its last try the poison event is set aside and left alone
            boolean setAside = TortureHarness.awaitTrue(Duration.ofSeconds(10),
                    () -> isDead(poisonId));
            long attemptsAtDeath = attempts(poisonId);
            TimeUnit.MILLISECONDS.sleep(2_500); // longer than the longest wait between tries
            long attemptsLater = attempts(poisonId);
            long poisonPublished = TortureHarness.queryLong(
                    "SELECT count(*) FROM outbox WHERE event_id = ?::uuid "
                            + "AND published_at IS NOT NULL", poisonId);
            boolean poisonInSink = TortureHarness.readSink(sink).stream()
                    .anyMatch(e -> poisonId.equals(Json.text(e, "eventId")));
            metrics.put("poison set aside", String.valueOf(setAside));
            metrics.put("poison attempts", attemptsAtDeath + " (2.5 s later: " + attemptsLater + ")");
            check(failures, setAside, "the poison event must be set aside");
            check(failures, attemptsAtDeath == MAX_ATTEMPTS,
                    "it must be set aside after " + MAX_ATTEMPTS + " tries, got " + attemptsAtDeath);
            check(failures, attemptsLater == attemptsAtDeath,
                    "a set-aside event must not be tried again, got " + attemptsLater);
            check(failures, poisonPublished == 0 && !poisonInSink,
                    "the poison event must stay unsent");
        } catch (Exception e) {
            e.printStackTrace();
            failures.add("scenario error: " + e);
        } finally {
            TortureReport.record(new TortureReport.Scenario(
                    "poison-event",
                    "an event that always fails stays first in line and blocks every event behind it",
                    "growing wait between tries, then set aside after max attempts",
                    "PUBLISHER_FAULT=poison-first; RELAY_MAX_ATTEMPTS=" + MAX_ATTEMPTS
                            + "; 1 poison deposit, then " + LATER_DEPOSITS + " more",
                    failures.isEmpty(), metrics, String.join("; ", failures)));
        }
        assertTrue(failures.isEmpty(), String.join("; ", failures));
    }

    private static long laterPublished(Path sink, String poisonId) {
        return TortureHarness.readSink(sink).stream()
                .map(e -> Json.text(e, "eventId"))
                .filter(id -> !id.equals(poisonId))
                .distinct().count();
    }

    private static long attempts(String eventId) {
        return TortureHarness.queryLong(
                "SELECT attempts FROM outbox WHERE event_id = ?::uuid", eventId);
    }

    private static boolean isDead(String eventId) {
        return TortureHarness.queryLong("SELECT count(*) FROM outbox WHERE event_id = ?::uuid "
                + "AND dead_at IS NOT NULL", eventId) == 1;
    }
}
