package com.nnviet.payment.torture.scenarios;

import com.nnviet.payment.testsupport.TestDb;
import com.nnviet.payment.torture.ServiceProcess;
import com.nnviet.payment.torture.TortureHarness;
import com.nnviet.payment.torture.TortureKafka;
import com.nnviet.payment.torture.TortureReport;
import io.vertx.core.json.JsonObject;
import org.junit.jupiter.api.Test;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import static com.nnviet.payment.torture.TortureHarness.check;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Deposits run nonstop while the broker is stopped, kept down, and started again.
 * Once it is back, the topic must hold every outbox event, and none may be set aside.
 */
class KafkaBrokerOutageTortureIT {

    private static final int PORT = 8193;
    private static final long LOAD_BEFORE_STOP_MS = 1_500;
    private static final long DEPOSIT_GAP_MS = 100;
    private static final long OUTAGE_MS = 8_000;
    // worst case, every try fails at once: waits 0.5 s then 1 s, so 8 s of outage gives
    // about 10 tries per event; a real try against a stopped broker takes up to 3.5 s
    private static final int MAX_ATTEMPTS = 20;

    @Test
    void brokerOutageLosesNoEvent() throws Exception {
        TortureHarness.requireInfrastructure();
        TortureKafka.require();
        String topic = TortureKafka.createTopic("broker-outage");
        List<String> failures = new ArrayList<>();
        LinkedHashMap<String, String> metrics = new LinkedHashMap<>();
        boolean brokerStopped = false;
        try (ServiceProcess service = ServiceProcess.start(PORT, Map.of(
                "PUBLISHER", "kafka",
                "KAFKA_TOPIC", topic,
                "RELAY_INTERVAL_MS", "200",
                "RELAY_RETRY_BASE_MS", "500",
                "RELAY_RETRY_MAX_MS", "1000",
                "RELAY_MAX_ATTEMPTS", String.valueOf(MAX_ATTEMPTS)))) {
            service.awaitHealthy(Duration.ofSeconds(30));
            String wallet = TortureHarness.createWallet(PORT, "outage-victim");

            Depositor depositor = new Depositor(wallet);
            Thread load = new Thread(depositor, "outage-depositor");
            load.start();
            Thread.sleep(LOAD_BEFORE_STOP_MS);
            TortureKafka.stopBroker();
            brokerStopped = true;
            long unsentAtStop = TortureHarness.queryLong(
                    "SELECT count(*) FROM outbox WHERE published_at IS NULL");
            Thread.sleep(OUTAGE_MS);
            depositor.stop = true;
            load.join(30_000);
            long attemptsDuringOutage = TortureHarness.queryLong(
                    "SELECT coalesce(max(attempts), 0) FROM outbox");
            TortureKafka.startBroker();
            brokerStopped = false;

            boolean drained = TortureHarness.awaitTrue(Duration.ofSeconds(60),
                    () -> TortureHarness.queryLong(
                            "SELECT count(*) FROM outbox WHERE published_at IS NULL") == 0);
            Set<String> outboxIds = outboxEventIds();
            List<JsonObject> records = TortureKafka.readAll(topic);
            Set<String> topicIds = records.stream()
                    .map(e -> e.getString("eventId")).collect(Collectors.toSet());
            Set<String> missing = new HashSet<>(outboxIds);
            missing.removeAll(topicIds);
            Set<String> unknown = new HashSet<>(topicIds);
            unknown.removeAll(outboxIds);
            long setAside = TortureHarness.queryLong(
                    "SELECT count(*) FROM outbox WHERE dead_at IS NOT NULL");

            metrics.put("deposits accepted / sent",
                    depositor.accepted + "/" + depositor.sent);
            metrics.put("events not yet published when the broker stopped",
                    String.valueOf(unsentAtStop));
            metrics.put("outage length (ms)", String.valueOf(OUTAGE_MS));
            metrics.put("max attempts on one event during outage",
                    attemptsDuringOutage + " (set aside at " + MAX_ATTEMPTS + ")");
            metrics.put("outbox drained after restart", String.valueOf(drained));
            metrics.put("outbox events", String.valueOf(outboxIds.size()));
            metrics.put("raw records on topic (duplicates allowed)",
                    String.valueOf(records.size()));
            metrics.put("distinct event ids on topic", String.valueOf(topicIds.size()));
            metrics.put("outbox events missing from topic", String.valueOf(missing.size()));
            metrics.put("events set aside", String.valueOf(setAside));

            check(failures, depositor.error == null, "depositor failed: " + depositor.error);
            check(failures, depositor.sent > 0 && depositor.accepted == depositor.sent,
                    "every deposit must succeed, broker down or not");
            check(failures, drained, "the outbox must drain once the broker is back");
            check(failures, missing.isEmpty(), "events missing from the topic: " + missing);
            check(failures, unknown.isEmpty(), "topic holds events not in the outbox: " + unknown);
            check(failures, setAside == 0, "no event may be set aside, got " + setAside);
        } catch (Exception e) {
            e.printStackTrace();
            failures.add("scenario error: " + e);
        } finally {
            // a broker left stopped would break every Kafka scenario after this one
            if (brokerStopped) {
                try {
                    TortureKafka.startBroker();
                } catch (Exception e) {
                    failures.add("broker restart failed: " + e);
                }
            }
            TortureReport.record(new TortureReport.Scenario(
                    "kafka-broker-outage",
                    "broker stops and stays down while money keeps moving",
                    "outbox keeps unsent events; relay retries with backoff; Kafka gives up "
                            + "before the relay timeout, so every failure is counted",
                    "a deposit every " + DEPOSIT_GAP_MS + " ms; broker stopped after "
                            + LOAD_BEFORE_STOP_MS + " ms, down " + OUTAGE_MS
                            + " ms, then started",
                    failures.isEmpty(), metrics, String.join("; ", failures)));
        }
        assertTrue(failures.isEmpty(), String.join("; ", failures));
    }

    /** Sends deposits back to back until stopped; every one must be accepted. */
    private static final class Depositor implements Runnable {

        private final String wallet;
        volatile boolean stop;
        volatile int sent;
        volatile int accepted;
        volatile Exception error;

        Depositor(String wallet) {
            this.wallet = wallet;
        }

        @Override
        public void run() {
            try {
                while (!stop) {
                    int status = TortureHarness.deposit(PORT, wallet, 100, "outage-" + sent)
                            .status();
                    sent++;
                    if (status == 201) {
                        accepted++;
                    }
                    Thread.sleep(DEPOSIT_GAP_MS);
                }
            } catch (Exception e) {
                error = e;
            }
        }
    }

    private static Set<String> outboxEventIds() throws Exception {
        Set<String> ids = new HashSet<>();
        try (Connection conn = TestDb.open(); Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery("SELECT event_id FROM outbox")) {
            while (rs.next()) {
                ids.add(rs.getString(1));
            }
        }
        return ids;
    }
}
