package com.bux.qa.eventflow.config;

import java.util.List;

/** Topic names from the Event Contract, plus the dead-letter topics the simulator uses. */
public final class Topics {
    public static final String TRANSFER_COMMANDS = "bux.transfers.commands";
    public static final String TRANSFER_EVENTS = "bux.transfers.events";
    public static final String SETTLEMENT_EVENTS = "bux.settlements.events";

    /**
     * Dead-letter topics, one per consumer group. NOT in the contract: the spec says nothing
     * about what happens to a bad message (raised in Part 3). This naming is our assumption.
     */
    public static String deadLetterFor(String consumerGroup) {
        return "bux.dlq." + consumerGroup;
    }

    public static final List<String> CONTRACT = List.of(TRANSFER_COMMANDS, TRANSFER_EVENTS, SETTLEMENT_EVENTS);

    public static List<String> all() {
        return List.of(TRANSFER_COMMANDS, TRANSFER_EVENTS, SETTLEMENT_EVENTS,
                deadLetterFor(ConsumerGroups.PAYMENT_PROCESSOR),
                deadLetterFor(ConsumerGroups.SETTLEMENT_SERVICE),
                deadLetterFor(ConsumerGroups.READ_MODEL_UPDATER));
    }

    private Topics() {}
}
