package com.bux.qa.eventflow.model;

import java.time.OffsetDateTime;
import java.util.UUID;

/**
 * Typed models for every event in the Event Contract. Tests validate the raw JSON against
 * the JSON Schema first (see ContractSchemas), then read it into one of these records.
 * Amounts stay as String on purpose: money is a decimal string on the wire (our assumption).
 */
public final class Events {

    public enum EventType { TransferInitiated, TransferProcessed, TransferCancelled, SettlementCreated }

    public record TransferInitiated(UUID eventId, String eventType, OffsetDateTime occurredAt, String transferId,
            String sourceAccountId, String destinationAccountId, String amount, String currency, String reference) {}

    public record TransferProcessed(UUID eventId, String eventType, OffsetDateTime occurredAt, String transferId,
            String status, String failureReason) {}

    public record TransferCancelled(UUID eventId, String eventType, OffsetDateTime occurredAt, String transferId) {}

    public record SettlementCreated(UUID eventId, String eventType, OffsetDateTime occurredAt, String settlementId,
            String transferId, String amount, String currency) {}

    private Events() {}
}
