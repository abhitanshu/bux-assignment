package com.bux.qa.eventflow.events;

import com.bux.qa.eventflow.model.Events.EventType;
import com.bux.qa.eventflow.schema.ContractSchemas;
import com.bux.qa.eventflow.support.Json;
import com.bux.qa.eventflow.support.Waits;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.stream.Collectors;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.header.Header;

/**
 * Listens to topics for the lifetime of a test class and keeps every message it sees.
 * Tests then WAIT FOR the event they expect instead of guessing when it lands.
 *
 * - No consumer group: partitions are assigned directly and read from the beginning, so the
 *   recorder never takes messages from the services under test and never commits anything.
 * - Every test owns its transferId, so other tests' events are simply filtered out.
 * - The background thread is the only one touching the KafkaConsumer (it is not thread-safe).
 */
public class EventRecorder implements AutoCloseable {
    private final KafkaConsumer<String, String> consumer;
    private final Admin admin;
    private final Waits waits;
    private final List<String> topics;
    private final List<RecordedEvent> events = new CopyOnWriteArrayList<>();
    private final Map<TopicPartition, Long> position = new ConcurrentHashMap<>();
    private final CountDownLatch assigned = new CountDownLatch(1);
    private final Thread pollThread;
    private volatile boolean running = true;

    public EventRecorder(List<String> brokers, List<String> topics, Waits waits) {
        this.consumer = KafkaClients.groupLessConsumer(brokers);
        this.admin = KafkaClients.admin(brokers);
        this.waits = waits;
        this.topics = topics;
        this.pollThread = Thread.ofPlatform().daemon().name("event-recorder").unstarted(this::pollLoop);
    }

    public EventRecorder start() {
        pollThread.start();
        try {
            assigned.await(); // returns as soon as partitions are assigned and rewound
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        return this;
    }

    private void pollLoop() {
        List<TopicPartition> partitions = topics.stream()
                .flatMap(t -> consumer.partitionsFor(t).stream().map(p -> new TopicPartition(t, p.partition())))
                .toList();
        consumer.assign(partitions);
        consumer.seekToBeginning(partitions);
        partitions.forEach(consumer::position); // force the seek now
        assigned.countDown();
        try {
            while (running) {
                for (ConsumerRecord<String, String> r : consumer.poll(Duration.ofMillis(100))) {
                    events.add(new RecordedEvent(r.topic(), r.partition(), r.offset(), r.key(), r.value(),
                            headers(r), Json.parse(r.value() == null ? "" : r.value())));
                    position.put(new TopicPartition(r.topic(), r.partition()), r.offset());
                }
            }
        } catch (WakeupException ignored) {
            // closing
        } finally {
            consumer.close();
        }
    }

    /** Every recorded message on a topic whose key or transferId matches. */
    public List<RecordedEvent> eventsFor(String transferId, String topic) {
        return events.stream()
                .filter(e -> e.topic().equals(topic))
                .filter(e -> transferId.equals(e.key()) || e.field("transferId").filter(transferId::equals).isPresent())
                .toList();
    }

    /** Recorded events of one type for a transfer, on any topic. */
    public List<RecordedEvent> eventsFor(String transferId, EventType type) {
        return events.stream()
                .filter(e -> e.field("eventType").filter(type.name()::equals).isPresent())
                .filter(e -> e.field("transferId").filter(transferId::equals).isPresent())
                .toList();
    }

    /**
     * Waits for an event to appear, validates it against its JSON Schema, and reads it into
     * the typed record. So "event arrived" is never enough: it must also match the contract.
     */
    public <T> Captured<T> waitForEvent(String topic, EventType type, String transferId, Class<T> as) {
        RecordedEvent record = waits.until(type + " for " + transferId + " on " + topic, () -> eventsFor(transferId, topic)
                .stream().filter(e -> e.field("eventType").filter(type.name()::equals).isPresent()).findFirst());
        ContractSchemas.assertValid(ContractSchemas.event(type.name()), record.body().orElseThrow(), type + " event");
        return new Captured<>(Json.read(record.body().orElseThrow(), as), record);
    }

    /** Waits for any message on a topic with this key (e.g. a dead-lettered one). */
    public RecordedEvent waitForMessage(String topic, String key) {
        return waits.until("a message with key " + key + " on " + topic, () -> events.stream()
                .filter(e -> e.topic().equals(topic) && key.equals(e.key())).findFirst());
    }

    /**
     * Waits until the recorder has read everything currently on a topic. Needed before
     * asserting that something is ABSENT: otherwise "not seen" could just mean "not read yet".
     */
    public void waitUntilCaughtUp(String topic) {
        Map<TopicPartition, Long> ends = endOffsets(topic);
        waits.untilTrue("the recorder to catch up with " + topic,
                () -> ends.entrySet().stream().allMatch(e -> e.getValue() == 0 || position.getOrDefault(e.getKey(), -1L) >= e.getValue() - 1),
                () -> "end offsets " + ends + ", recorder at " + position);
    }

    private Map<TopicPartition, Long> endOffsets(String topic) {
        try {
            var partitions = admin.describeTopics(List.of(topic)).allTopicNames().get().get(topic).partitions();
            Map<TopicPartition, OffsetSpec> request = new HashMap<>();
            partitions.forEach(p -> request.put(new TopicPartition(topic, p.partition()), OffsetSpec.latest()));
            return admin.listOffsets(request).all().get().entrySet().stream()
                    .collect(Collectors.toMap(Map.Entry::getKey, e -> e.getValue().offset()));
        } catch (Exception e) {
            throw new IllegalStateException("Cannot read end offsets of " + topic, e);
        }
    }

    private static Map<String, String> headers(ConsumerRecord<String, String> r) {
        Map<String, String> out = new HashMap<>();
        for (Header h : r.headers()) out.put(h.key(), h.value() == null ? null : new String(h.value(), StandardCharsets.UTF_8));
        return out;
    }

    @Override
    public void close() {
        running = false;
        consumer.wakeup();
        try {
            pollThread.join(5_000);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        admin.close();
    }

    /** A typed, schema-checked event plus where it sat on the topic. */
    public record Captured<T>(T event, RecordedEvent record) {}

    public Optional<RecordedEvent> last(String transferId, EventType type) {
        List<RecordedEvent> all = eventsFor(transferId, type);
        return all.isEmpty() ? Optional.empty() : Optional.of(all.getLast());
    }
}
