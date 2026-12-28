package com.nnviet.payment.outbox;

import com.nnviet.payment.common.Json;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.errors.RecordTooLargeException;
import org.apache.kafka.common.errors.SerializationException;

import java.time.Duration;
import java.util.concurrent.ExecutionException;

/**
 * Sends each event to one Kafka topic, keyed by eventId, so no ordering is promised.
 * A publish returns once the broker acks. Errors caused by the event itself become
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

    /** Blocks until the ack or Kafka's own time limits, checked at boot to end before the relay's. */
    @Override
    public void publish(OutboxEvent event) throws Exception {
        ProducerRecord<String, String> record = new ProducerRecord<>(
                topic, event.eventId().toString(), Json.write(event.toJson()));
        try {
            producer.send(record).get();
        } catch (ExecutionException e) {
            // Kafka's error is the cause; classify looks only at the exception it is given
            throw classify(e.getCause() instanceof Exception cause ? cause : e);
        } catch (RuntimeException e) {
            throw classify(e);
        }
    }

    // short on purpose: a wrong "permanent" sets a healthy event aside, a missed one only retries
    private static Exception classify(Exception error) {
        if (error instanceof RecordTooLargeException || error instanceof SerializationException) {
            return new PermanentPublishException("kafka rejected the event", error);
        }
        return error;
    }

    /** Blocks up to 2 s; a plain close() waits forever for a dead broker. */
    @Override
    public void close() {
        producer.close(CLOSE_WAIT);
    }
}
