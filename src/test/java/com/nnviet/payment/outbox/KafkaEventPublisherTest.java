package com.nnviet.payment.outbox;

import com.nnviet.payment.common.Json;
import org.apache.kafka.clients.producer.Callback;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.errors.RecordTooLargeException;
import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Publisher contract on a MockProducer, plus one real producer pointed at a dead port. */
class KafkaEventPublisherTest {

    private static final String TOPIC = "test-events";
    private static final long RELAY_PUBLISH_TIMEOUT_MS = 5_000;
    // generous: a cold first test on a slow machine can take over a second
    private static final long WAIT_S = 5;

    private final ExecutorService publishThread =
            Executors.newSingleThreadExecutor(r -> new Thread(r, "outbox-publish-test"));
    private final ThreadRecordingProducer producer = new ThreadRecordingProducer();
    private final KafkaEventPublisher publisher = new KafkaEventPublisher(producer, TOPIC);

    @AfterEach
    void stop() {
        publishThread.shutdownNow();
    }

    @Test
    void publishSendsOnTheCallersThreadAndReturnsOnAck() throws Exception {
        OutboxEvent event = event();
        Future<?> done = publishOnThread(publisher, event);
        awaitSent();

        assertEquals("outbox-publish-test", producer.sendThread);
        assertFalse(done.isDone(), "must wait for the broker's ack");
        producer.completeNext();
        done.get(WAIT_S, TimeUnit.SECONDS);

        ProducerRecord<String, String> record = producer.history().get(0);
        assertEquals(TOPIC, record.topic());
        assertEquals(event.eventId().toString(), record.key());
        assertEquals("{\"eventId\":\"" + event.eventId()
                + "\",\"eventType\":\"DEPOSIT\",\"payload\":{\"amount\":1000}}", record.value());
    }

    @Test
    void brokerErrorFailsWithKafkasOwnException() throws Exception {
        Future<?> done = publishOnThread(publisher, event());
        awaitSent();
        TimeoutException brokerError = new TimeoutException("not acked in time");
        producer.errorNext(brokerError);

        ExecutionException failure = assertThrows(ExecutionException.class,
                () -> done.get(WAIT_S, TimeUnit.SECONDS));
        assertSame(brokerError, failure.getCause());
    }

    @Test
    void anEventKafkaRejectsForGoodFailsAsPermanent() throws Exception {
        Future<?> done = publishOnThread(publisher, event());
        awaitSent();
        RecordTooLargeException tooLarge = new RecordTooLargeException("too large");
        producer.errorNext(tooLarge);

        ExecutionException failure = assertThrows(ExecutionException.class,
                () -> done.get(WAIT_S, TimeUnit.SECONDS));
        assertInstanceOf(PermanentPublishException.class, failure.getCause());
        assertSame(tooLarge, failure.getCause().getCause());
    }

    @Test
    void aSerializationErrorThrownBySendFailsAsPermanent() {
        SerializationException thrown = new SerializationException("cannot serialize");
        producer.sendException = thrown;

        ExecutionException failure = assertThrows(ExecutionException.class,
                () -> publishOnThread(publisher, event()).get(WAIT_S, TimeUnit.SECONDS));
        assertInstanceOf(PermanentPublishException.class, failure.getCause());
        assertSame(thrown, failure.getCause().getCause());
    }

    @Test
    void deadBrokerFailsWithKafkasErrorBeforeTheRelayTimeout() {
        KafkaSettings settings = new KafkaSettings("localhost:1", TOPIC, 1_000, 1_500, 2_500);
        settings.checkFitsWithin(RELAY_PUBLISH_TIMEOUT_MS);
        try (KafkaEventPublisher real = KafkaEventPublisher.create(settings)) {
            long start = System.nanoTime();
            ExecutionException failure = assertThrows(ExecutionException.class,
                    () -> publishOnThread(real, event())
                            .get(RELAY_PUBLISH_TIMEOUT_MS, TimeUnit.MILLISECONDS));
            long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);

            assertInstanceOf(KafkaException.class, failure.getCause());
            assertTrue(elapsedMs < RELAY_PUBLISH_TIMEOUT_MS,
                    "Kafka must give up first, took " + elapsedMs + " ms");
        }
    }

    @Test
    void bootRejectsKafkaWaitsThatOutlastTheRelay() {
        new KafkaSettings("localhost:9092", TOPIC, 1_000, 1_500, 2_500)
                .checkFitsWithin(RELAY_PUBLISH_TIMEOUT_MS);
        KafkaSettings tooSlow = new KafkaSettings("localhost:9092", TOPIC, 1_000, 3_000, 4_000);
        assertThrows(IllegalArgumentException.class,
                () -> tooSlow.checkFitsWithin(RELAY_PUBLISH_TIMEOUT_MS));
    }

    private Future<?> publishOnThread(KafkaEventPublisher target, OutboxEvent event) {
        return publishThread.submit(() -> {
            target.publish(event);
            return null;
        });
    }

    private void awaitSent() throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(WAIT_S);
        while (producer.history().isEmpty() && System.nanoTime() < deadline) {
            Thread.sleep(10);
        }
        assertEquals(1, producer.history().size(), "exactly one send expected");
    }

    private static OutboxEvent event() {
        return new OutboxEvent(UUID.randomUUID(), "DEPOSIT",
                Json.object().put("amount", 1_000));
    }

    /** MockProducer that remembers which thread called send(). */
    private static final class ThreadRecordingProducer extends MockProducer<String, String> {

        volatile String sendThread;

        ThreadRecordingProducer() {
            super(false, null, new StringSerializer(), new StringSerializer());
        }

        @Override
        public synchronized Future<RecordMetadata> send(ProducerRecord<String, String> record,
                                                        Callback callback) {
            sendThread = Thread.currentThread().getName();
            return super.send(record, callback);
        }
    }
}
