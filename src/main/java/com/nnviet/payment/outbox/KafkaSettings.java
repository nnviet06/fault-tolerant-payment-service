package com.nnviet.payment.outbox;

import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;

import java.util.Map;

/**
 * Kafka producer settings. Its wait limits must end before the relay's publish timeout,
 * so a failure carries Kafka's own error and no publish thread stays blocked.
 */
public record KafkaSettings(String bootstrap, String topic, long maxBlockMs,
                            long requestTimeoutMs, long deliveryTimeoutMs) {

    /** Fails at boot unless send() blocking plus delivery waiting ends before the relay gives up. */
    public void checkFitsWithin(long relayPublishTimeoutMs) {
        if (maxBlockMs + deliveryTimeoutMs >= relayPublishTimeoutMs) {
            throw new IllegalArgumentException("kafka max block (" + maxBlockMs
                    + " ms) + delivery timeout (" + deliveryTimeoutMs
                    + " ms) must be shorter than the relay publish timeout ("
                    + relayPublishTimeoutMs + " ms)");
        }
    }

    public Map<String, Object> producerConfig() {
        return Map.of(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap,
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class,
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class,
                // already the defaults; stated because the relay's contract depends on them
                ProducerConfig.ACKS_CONFIG, "all",
                ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true,
                // Kafka requires delivery >= request + linger; linger 0 keeps that simple
                ProducerConfig.LINGER_MS_CONFIG, 0,
                ProducerConfig.MAX_BLOCK_MS_CONFIG, maxBlockMs,
                ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, (int) requestTimeoutMs,
                ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, (int) deliveryTimeoutMs);
    }
}
