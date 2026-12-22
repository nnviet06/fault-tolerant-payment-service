package com.nnviet.payment.outbox;

import io.smallrye.mutiny.Uni;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.errors.RecordTooLargeException;
import org.apache.kafka.common.errors.SerializationException;

import java.time.Duration;
import java.util.concurrent.CompletableFuture;

/**
 * Sends each event to one Kafka topic, keyed by eventId, so no ordering is promised.
 * A publish completes once the broker acks. Errors caused by the event itself become
 * PermanentPublishException; every other Kafka error is passed on as is, to be retried.
 */
public class KafkaEventPublisher implements EventPublisher, AutoCloseable {

    private static final Duration CLOSE_WAIT = Duration.ofSeconds(2);

    private final Producer<String, String> producer;
    private final String topic;

    public KafkaEventPublisher(Producer<String, String> producer, String topic) {
        this.producer = producer;
        this.topic = topic;
    }

    public static KafkaEventPublisher create(KafkaSettings settings) {
        return new KafkaEventPublisher(
                new KafkaProducer<>(settings.producerConfig()), settings.topic());
    }

    @Override
    public Uni<Void> publish(OutboxEvent event) {
        // lazy: send() can block up to max.block.ms, so it runs on the subscriber's thread
        return Uni.createFrom().completionStage(() -> send(event));
    }

    private CompletableFuture<Void> send(OutboxEvent event) {
        CompletableFuture<Void> acked = new CompletableFuture<>();
        ProducerRecord<String, String> record = new ProducerRecord<>(
                topic, event.eventId().toString(), event.toJson().encode());
        try {
            // runs on the producer's I/O thread: complete the future, nothing else
            producer.send(record, (metadata, error) -> {
                if (error == null) {
                    acked.complete(null);
                } else {
                    acked.completeExceptionally(classify(error));
                }
            });
        } catch (RuntimeException e) {
            acked.completeExceptionally(classify(e));
        }
        return acked;
    }

    // short on purpose: a wrong "permanent" sets a healthy event aside, a missed one only retries
    private static Throwable classify(Throwable error) {
        if (error instanceof RecordTooLargeException || error instanceof SerializationException) {
            return new PermanentPublishException("kafka rejected the event", error);
        }
        return error;
    }

    /** Bounded, since a plain close() waits forever for a dead broker. Blocking: keep off the event loop. */
    @Override
    public void close() {
        producer.close(CLOSE_WAIT);
    }
}
