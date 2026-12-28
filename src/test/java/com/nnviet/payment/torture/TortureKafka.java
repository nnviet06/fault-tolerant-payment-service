package com.nnviet.payment.torture;

import com.fasterxml.jackson.databind.node.ObjectNode;
import com.nnviet.payment.testsupport.Json;
import com.nnviet.payment.testsupport.TestDb;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Assumptions;

import java.io.File;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/** Kafka helpers for torture scenarios: availability, topics, reading back, broker stop/start. */
public final class TortureKafka {

    public static final String BOOTSTRAP = "localhost:9092";

    private TortureKafka() {
    }

    /** Skips the scenario when Kafka is down; with REQUIRE_DB=true (CI) it fails instead. */
    public static void require() {
        boolean up = reachable();
        if (!up && TestDb.required()) {
            throw new IllegalStateException(
                    "REQUIRE_DB=true but Kafka is unreachable at " + BOOTSTRAP);
        }
        Assumptions.assumeTrue(up, "requires the docker-compose Kafka (run: docker compose up -d)");
    }

    /** One partition, made before the service starts: a first send must not wait for auto-create. */
    public static String createTopic(String scenario) throws Exception {
        String topic = "torture-" + scenario + "-" + System.currentTimeMillis();
        try (Admin admin = admin()) {
            admin.createTopics(List.of(new NewTopic(topic, 1, (short) 1)))
                    .all().get(10, TimeUnit.SECONDS);
        }
        return topic;
    }

    /** Every record on the topic, from the start, as the event JSON the publisher wrote. */
    public static List<ObjectNode> readAll(String topic) {
        TopicPartition partition = new TopicPartition(topic, 0);
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP,
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class))) {
            consumer.assign(List.of(partition));
            consumer.seekToBeginning(List.of(partition));
            long end = consumer.endOffsets(List.of(partition)).get(partition);
            List<ObjectNode> events = new ArrayList<>();
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
            while (consumer.position(partition) < end && System.nanoTime() < deadline) {
                for (ConsumerRecord<String, String> record : consumer.poll(Duration.ofMillis(500))) {
                    events.add(Json.parse(record.value()));
                }
            }
            return events;
        }
    }

    public static void stopBroker() throws Exception {
        compose("stop", "kafka");
    }

    /** Starts the broker and waits until it answers again. */
    public static void startBroker() throws Exception {
        compose("start", "kafka");
        if (!TortureHarness.awaitTrue(Duration.ofSeconds(60), TortureKafka::reachable)) {
            throw new IllegalStateException("Kafka did not come back within 60 s");
        }
    }

    private static boolean reachable() {
        try (Admin admin = admin()) {
            admin.describeCluster().nodes().get(5, TimeUnit.SECONDS);
            return true;
        } catch (Exception e) {
            return false;
        }
    }

    private static Admin admin() {
        return Admin.create(Map.of(
                AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP,
                AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, 5_000,
                AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, 5_000));
    }

    // stop/start, never down: down removes the container and the broker's data with it
    private static void compose(String... args) throws Exception {
        String composeFile = System.getProperty("torture.compose", "docker-compose.yml");
        List<String> command = new ArrayList<>(List.of("docker", "compose", "-f", composeFile));
        command.addAll(List.of(args));
        Process process = new ProcessBuilder(command)
                .redirectErrorStream(true)
                .redirectOutput(ProcessBuilder.Redirect.DISCARD)
                .start();
        if (!process.waitFor(60, TimeUnit.SECONDS) || process.exitValue() != 0) {
            process.destroyForcibly();
            throw new IllegalStateException("command failed: " + String.join(" ", command)
                    + " (compose file " + new File(composeFile).getAbsolutePath() + ")");
        }
    }
}
