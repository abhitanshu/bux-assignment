package com.bux.qa.simulator;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Base for a simulated consumer service. Behaves the way the real services are assumed to
 * (Part 1):
 *  - at-least-once: offsets are committed manually, only after a message is fully handled;
 *  - output is published BEFORE the offset is committed;
 *  - a bad message (not JSON, or failing the service's own checks) is logged and sent to a
 *    dead-letter topic, then skipped. It never crashes the consumer or blocks the partition.
 */
abstract class ConsumerService implements AutoCloseable {
    static final ObjectMapper JSON = new ObjectMapper();

    protected final Logger log;
    protected final String groupId;
    private final List<String> topics;
    private final KafkaConsumer<String, String> consumer;
    protected final KafkaProducer<String, String> producer;
    private final CountDownLatch assigned = new CountDownLatch(1);
    private final Thread thread;
    private volatile boolean running = true;

    ConsumerService(List<String> brokers, String groupId, List<String> topics) {
        this.groupId = groupId;
        this.topics = topics;
        this.log = LoggerFactory.getLogger("sim." + groupId);
        Properties c = new Properties();
        c.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, String.join(",", brokers));
        c.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        c.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        c.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        c.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        c.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        this.consumer = new KafkaConsumer<>(c);
        this.producer = producer(brokers, groupId);
        this.thread = Thread.ofPlatform().daemon().name("sim-" + groupId).unstarted(this::loop);
    }

    static KafkaProducer<String, String> producer(List<String> brokers, String clientId) {
        Properties p = new Properties();
        p.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, String.join(",", brokers));
        p.put(ProducerConfig.CLIENT_ID_CONFIG, "sim-" + clientId);
        p.put(ProducerConfig.ACKS_CONFIG, "all");
        p.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
        p.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        p.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        return new KafkaProducer<>(p);
    }

    /** Starts consuming and returns once this service owns its partitions. */
    void start() throws InterruptedException {
        thread.start();
        assigned.await();
    }

    /** Returns a reason if the event is unusable for this service, or empty if it is fine. */
    protected abstract Optional<String> problemWith(JsonNode event);

    protected abstract void handle(JsonNode event) throws Exception;

    private void loop() {
        consumer.subscribe(topics, new ConsumerRebalanceListener() {
            @Override public void onPartitionsRevoked(java.util.Collection<TopicPartition> p) {}
            @Override public void onPartitionsAssigned(java.util.Collection<TopicPartition> p) { assigned.countDown(); }
        });
        try {
            while (running) {
                for (ConsumerRecord<String, String> record : consumer.poll(Duration.ofMillis(100))) {
                    process(record);
                    consumer.commitSync(Map.of(new TopicPartition(record.topic(), record.partition()),
                            new OffsetAndMetadata(record.offset() + 1)));
                }
            }
        } catch (WakeupException ignored) {
            // shutting down
        } finally {
            consumer.close();
        }
    }

    private void process(ConsumerRecord<String, String> record) {
        JsonNode event;
        try {
            event = JSON.readTree(record.value());
            if (event == null || !event.isObject()) throw new IllegalArgumentException("not a JSON object");
        } catch (Exception e) {
            deadLetter(record, "unparseable JSON");
            return;
        }
        Optional<String> problem = problemWith(event);
        if (problem.isPresent()) {
            deadLetter(record, problem.get());
            return;
        }
        try {
            handle(event);
        } catch (Exception e) {
            deadLetter(record, "handler error: " + e.getMessage());
        }
    }

    private void deadLetter(ConsumerRecord<String, String> record, String reason) {
        log.warn("Dead-lettering {}[{}]@{}: {}", record.topic(), record.partition(), record.offset(), reason);
        ProducerRecord<String, String> dlq = new ProducerRecord<>("bux.dlq." + groupId, record.key(), record.value());
        dlq.headers().add("dlq-reason", reason.getBytes(StandardCharsets.UTF_8));
        dlq.headers().add("dlq-source", (record.topic() + "[" + record.partition() + "]@" + record.offset()).getBytes(StandardCharsets.UTF_8));
        send(dlq);
    }

    protected void publish(String topic, String key, Object event) {
        try {
            send(new ProducerRecord<>(topic, key, JSON.writeValueAsString(event)));
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    private void send(ProducerRecord<String, String> record) {
        try {
            producer.send(record).get(); // wait for the broker ack before we commit the input offset
        } catch (Exception e) {
            throw new IllegalStateException("Publish failed", e);
        }
    }

    // ---- small field checks each service uses to validate its own input -------------------
    protected static boolean text(JsonNode e, String field) {
        JsonNode n = e.get(field);
        return n != null && n.isTextual() && !n.asText().isBlank();
    }

    protected static Optional<String> require(JsonNode e, String... fields) {
        for (String f : fields) if (!text(e, f)) return Optional.of("missing or invalid field '" + f + "'");
        return Optional.empty();
    }

    @Override
    public void close() {
        running = false;
        consumer.wakeup();
        try {
            thread.join(5_000);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        producer.close();
    }
}
