package com.bux.qa.eventflow.events;

import com.bux.qa.eventflow.support.Json;
import java.util.List;
import java.util.concurrent.ExecutionException;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;

/**
 * Publishes events straight onto a topic, the way an upstream service would. Used for cases
 * the REST API cannot produce: malformed events, duplicates, replays.
 */
public class EventPublisher implements AutoCloseable {
    private final KafkaProducer<String, String> producer;

    public EventPublisher(List<String> brokers) {
        this.producer = KafkaClients.producer(brokers, "qa-publisher");
    }

    /** Publishes an object as JSON. Returns where it landed, so a test can wait for consumers to pass it. */
    public TopicPosition publish(String topic, String key, Object event) {
        return publishRaw(topic, key, Json.write(event));
    }

    /** Publishes exact bytes: a captured event unchanged, or something deliberately broken. */
    public TopicPosition publishRaw(String topic, String key, String value) {
        try {
            RecordMetadata meta = producer.send(new ProducerRecord<>(topic, key, value)).get();
            return TopicPosition.of(meta.topic(), meta.partition(), meta.offset());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        } catch (ExecutionException e) {
            throw new IllegalStateException("Publish to " + topic + " failed", e.getCause());
        }
    }

    @Override
    public void close() {
        producer.close();
    }
}
