package com.bux.qa.eventflow.events;

/** Where a message sits: enough to ask "has consumer X read past it yet?". */
public interface TopicPosition {
    String topic();

    int partition();

    long offset();

    static TopicPosition of(String topic, int partition, long offset) {
        record Position(String topic, int partition, long offset) implements TopicPosition {}
        return new Position(topic, partition, offset);
    }
}
