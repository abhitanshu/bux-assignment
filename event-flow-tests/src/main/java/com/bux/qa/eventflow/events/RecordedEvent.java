package com.bux.qa.eventflow.events;

import com.fasterxml.jackson.databind.JsonNode;
import java.util.Map;
import java.util.Optional;

/** One message as it was on the topic: where it sat, its key, raw value and headers. */
public record RecordedEvent(String topic, int partition, long offset, String key, String raw,
        Map<String, String> headers, Optional<JsonNode> body) implements TopicPosition {

    public Optional<String> field(String name) {
        return body.map(b -> b.get(name)).filter(n -> n != null && !n.isNull()).map(JsonNode::asText);
    }
}
