package com.nnviet.payment.torture.scenarios;

import com.fasterxml.jackson.databind.node.ObjectNode;
import com.nnviet.payment.testsupport.Json;
import com.nnviet.payment.testsupport.TestDb;
import com.nnviet.payment.torture.ServiceProcess;
import com.nnviet.payment.torture.TortureHarness;
import com.nnviet.payment.torture.TortureKafka;
import com.nnviet.payment.torture.TortureReport;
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
 * A poison event is set aside, then the broker stays down longer than the try limit while
 * deposits keep coming. Only the poison may be set aside; every other event must reach the topic.
 */
class KafkaBrokerOutageTortureIT {

    private static final int PORT = 8193;
    private static final long LOAD_BEFORE_STOP_MS = 1_500;
    private static final long DEPOSIT_GAP_MS = 100;
    // low on purpose: the outage must outlast the limit
    private static final int MAX_ATTEMPTS = 3;
    private static final String HEALTHY = "event_id <> ?::uuid";

    @Test
    void brokerOutageSetsNoHealthyEventAside() throws Exception {
        TortureHarness.requireInfrastructure();
        TortureKafka.require();
        String topic = TortureKafka.createTopic("broker-outage");
        List<String> failures = new ArrayList<>();
        LinkedHashMap<String, String> metrics = new LinkedHashMap<>();
        boolean brokerStopped = false;
        try (ServiceProcess service = ServiceProcess.start(PORT, Map.of(
                "PUBLISHER", "kafka",
                "KAFKA_TOPIC", topic,
                "PUBLISHER_FAULT", "poison-first",
                "RELAY_INTERVAL_MS", "200",
                "RELAY_RETRY_BASE_MS", "200",
                "RELAY_RETRY_MAX_MS", "500",
                "RELAY_MAX_ATTEMPTS", String.valueOf(MAX_ATTEMPTS),
                // short Kafka waits, so a try against the stopped broker takes about 1 s
                "KAFKA_MAX_BLOCK_MS", "500",
                "KAFKA_REQUEST_TIMEOUT_MS", "700",
                "KAFKA_DELIVERY_TIMEOUT_MS", "1000"))) {
            service.awaitHealthy(Duration.ofSeconds(30));
            String wallet = TortureHarness.createWallet(PORT, "outage-victim");

            // the first event the relay sees becomes the poison
            check(failures, TortureHarness.deposit(PORT, wallet, 100, "outage-poison")
                    .status() == 201, "the poison deposit must succeed");
            String poison = TortureHarness.queryString(
                    "SELECT event_id::text FROM outbox ORDER BY id LIMIT 1");
            boolean poisonSetAside = TortureHarness.awaitTrue(Duration.ofSeconds(15),
                    () -> TortureHarness.queryLong("SELECT count(*) FROM outbox "
                            + "WHERE event_id = ?::uuid AND dead_at IS NOT NULL", poison) == 1);

            Depositor depositor = new Depositor(wallet);
            Thread load = new Thread(depositor, "outage-depositor");
            load.start();
            Thread.sleep(LOAD_BEFORE_STOP_MS);
            TortureKafka.stopBroker();
            brokerStopped = true;
            long unsentAtStop = TortureHarness.queryLong("SELECT count(*) FROM outbox "
                    + "WHERE published_at IS NULL AND " + HEALTHY, poison);
            long stoppedAt = System.nanoTime();
            // down until a healthy event outlasts the limit, or (bug) is set aside
            boolean limitReached = TortureHarness.awaitTrue(Duration.ofSeconds(30),
                    () -> TortureHarness.queryLong("SELECT count(*) FROM outbox WHERE "
                            + HEALTHY + " AND (attempts > ? OR dead_at IS NOT NULL)",
                            poison, MAX_ATTEMPTS) > 0);
            long outageMs = (System.nanoTime() - stoppedAt) / 1_000_000;
            depositor.stop = true;
            load.join(30_000);
            long maxHealthyAttempts = TortureHarness.queryLong(
                    "SELECT coalesce(max(attempts), 0) FROM outbox WHERE " + HEALTHY, poison);
            TortureKafka.startBroker();
            brokerStopped = false;

            boolean drained = TortureHarness.awaitTrue(Duration.ofSeconds(60),
                    () -> TortureHarness.queryLong("SELECT count(*) FROM outbox "
                            + "WHERE published_at IS NULL AND " + HEALTHY, poison) == 0);
            Set<String> healthyIds = outboxEventIds();
            healthyIds.remove(poison);
            List<ObjectNode> records = TortureKafka.readAll(topic);
            Set<String> topicIds = records.stream()
                    .map(e -> Json.text(e, "eventId")).collect(Collectors.toSet());
            Set<String> missing = new HashSet<>(healthyIds);
            missing.removeAll(topicIds);
            Set<String> unknown = new HashSet<>(topicIds);
            unknown.removeAll(healthyIds);
            long healthySetAside = TortureHarness.queryLong("SELECT count(*) FROM outbox "
                    + "WHERE dead_at IS NOT NULL AND " + HEALTHY, poison);
            long poisonFailures = TortureHarness.queryLong(
                    "SELECT failures FROM outbox WHERE event_id = ?::uuid", poison);
            long healthyFailures = TortureHarness.queryLong(
                    "SELECT coalesce(sum(failures), 0) FROM outbox WHERE " + HEALTHY, poison);

            metrics.put("poison set aside before the outage", String.valueOf(poisonSetAside));
            metrics.put("deposits accepted / sent",
                    depositor.accepted + "/" + depositor.sent);
            metrics.put("healthy events not yet published when the broker stopped",
                    String.valueOf(unsentAtStop));
            metrics.put("outage length (ms)", String.valueOf(outageMs));
            metrics.put("max attempts on one healthy event",
                    maxHealthyAttempts + " (try limit " + MAX_ATTEMPTS + ")");
            metrics.put("healthy events drained after restart", String.valueOf(drained));
            metrics.put("healthy outbox events", String.valueOf(healthyIds.size()));
            metrics.put("raw records on topic (duplicates allowed)",
                    String.valueOf(records.size()));
            metrics.put("distinct event ids on topic", String.valueOf(topicIds.size()));
            metrics.put("healthy events missing from topic", String.valueOf(missing.size()));
            metrics.put("healthy events set aside", String.valueOf(healthySetAside));
            metrics.put("counted failures: poison / all healthy events",
                    poisonFailures + " / " + healthyFailures);

            check(failures, poisonSetAside, "the poison must be set aside before the outage");
            check(failures, depositor.error == null, "depositor failed: " + depositor.error);
            check(failures, depositor.sent > 0 && depositor.accepted == depositor.sent,
                    "every deposit must succeed, broker down or not");
            check(failures, limitReached && maxHealthyAttempts > MAX_ATTEMPTS,
                    "the outage must outlast the try limit, max attempts " + maxHealthyAttempts);
            check(failures, healthySetAside == 0,
                    "no healthy event may be set aside, got " + healthySetAside);
            check(failures, poisonFailures == MAX_ATTEMPTS,
                    "the poison must count " + MAX_ATTEMPTS + " failures, got " + poisonFailures);
            check(failures, healthyFailures == 0,
                    "an outage must not count against healthy events, got " + healthyFailures);
            check(failures, drained, "healthy events must drain once the broker is back");
            check(failures, missing.isEmpty(), "events missing from the topic: " + missing);
            check(failures, unknown.isEmpty(),
                    "topic holds events that should not be there: " + unknown);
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
                    "broker stays down longer than the try limit while money keeps moving",
                    "outbox keeps unsent events; a failure counts toward set-aside only when "
                            + "the publisher blames the event",
                    "poison-first; try limit " + MAX_ATTEMPTS + "; a deposit every "
                            + DEPOSIT_GAP_MS + " ms; broker stopped after "
                            + LOAD_BEFORE_STOP_MS + " ms until a healthy event outlasts the "
                            + "limit, then started",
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
