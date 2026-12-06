package com.bux.qa.eventflow.events;

import com.bux.qa.eventflow.support.Waits;
import java.util.List;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;

/**
 * Answers "has this service finished with this message yet?" by reading the consumer
 * group's committed offset from the broker.
 *
 * This is how tests prove that something did NOT happen (no settlement, no downstream event)
 * without a fixed sleep: once a service has committed past a message, it has handled it, so
 * anything it was going to publish for it is already on the topic.
 *
 * Assumption: services commit only after handling a message (at-least-once), and publish
 * their output before committing. Matches Part 1; stated in the README.
 */
public class ConsumerProgress implements AutoCloseable {
    private final Admin admin;
    private final Waits waits;

    public ConsumerProgress(List<String> brokers, Waits waits) {
        this.admin = KafkaClients.admin(brokers);
        this.waits = waits;
    }

    public long committedOffset(String groupId, String topic, int partition) {
        try {
            OffsetAndMetadata committed = admin.listConsumerGroupOffsets(groupId).partitionsToOffsetAndMetadata().get()
                    .get(new TopicPartition(topic, partition));
            return committed == null ? -1 : committed.offset();
        } catch (Exception e) {
            throw new IllegalStateException("Cannot read offsets of group " + groupId, e);
        }
    }

    /** Waits until the group has committed past this message. Committed offset = next to read, so "past N" means > N. */
    public void waitUntilConsumed(String groupId, TopicPosition message) {
        waits.untilTrue(
                "consumer group '" + groupId + "' to commit past " + message.topic() + "[" + message.partition() + "]@" + message.offset(),
                () -> committedOffset(groupId, message.topic(), message.partition()) > message.offset(),
                () -> "committed=" + committedOffset(groupId, message.topic(), message.partition()));
    }

    @Override
    public void close() {
        admin.close();
    }
}
