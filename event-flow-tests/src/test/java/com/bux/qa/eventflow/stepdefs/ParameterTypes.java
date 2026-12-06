package com.bux.qa.eventflow.stepdefs;

import com.bux.qa.eventflow.config.ConsumerGroups;
import com.bux.qa.eventflow.config.Topics;
import com.bux.qa.eventflow.model.Events.EventType;
import io.cucumber.java.ParameterType;

/** Names used in the feature files, mapped to the framework's constants. */
public class ParameterTypes {

    @ParameterType("TransferInitiated|TransferProcessed|TransferCancelled|SettlementCreated")
    public EventType event(String name) {
        return EventType.valueOf(name);
    }

    @ParameterType("commands|transfer events|settlement events")
    public String topic(String name) {
        return switch (name) {
            case "commands" -> Topics.TRANSFER_COMMANDS;
            case "transfer events" -> Topics.TRANSFER_EVENTS;
            case "settlement events" -> Topics.SETTLEMENT_EVENTS;
            default -> throw new IllegalArgumentException(name);
        };
    }

    @ParameterType("Payment Processor|Settlement service|Read Model Updater")
    public String consumer(String name) {
        return switch (name) {
            case "Payment Processor" -> ConsumerGroups.PAYMENT_PROCESSOR;
            case "Settlement service" -> ConsumerGroups.SETTLEMENT_SERVICE;
            case "Read Model Updater" -> ConsumerGroups.READ_MODEL_UPDATER;
            default -> throw new IllegalArgumentException(name);
        };
    }
}
