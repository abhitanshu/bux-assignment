package com.bux.qa.simulator;

import com.fasterxml.jackson.databind.JsonNode;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.LockSupport;

/**
 * Consumes bux.transfers.events and bux.settlements.events and updates the views behind the
 * GET endpoints. Ignores events already applied (by eventId) and never moves a transfer out
 * of a final status. READ_MODEL_LAG_MS adds artificial slowness, to show the tests wait for
 * the read model rather than assume it is instant.
 */
final class ReadModelUpdater extends ConsumerService {
    private static final Set<String> FINAL = Set.of("SETTLED", "FAILED", "CANCELLED");
    private final SimStore store;
    private final Duration lag;
    private final Set<String> applied = ConcurrentHashMap.newKeySet();

    ReadModelUpdater(List<String> brokers, SimStore store, Duration lag) {
        super(brokers, "read-model-updater", List.of("bux.transfers.events", "bux.settlements.events"));
        this.store = store;
        this.lag = lag;
    }

    @Override
    protected Optional<String> problemWith(JsonNode e) {
        return switch (e.path("eventType").asText()) {
            case "TransferProcessed" -> require(e, "eventId", "transferId", "status");
            case "TransferCancelled" -> require(e, "eventId", "transferId");
            case "SettlementCreated" -> require(e, "eventId", "settlementId", "transferId", "amount", "currency");
            default -> Optional.of("unknown eventType");
        };
    }

    @Override
    protected void handle(JsonNode e) {
        if (!applied.add(e.get("eventId").asText())) return;
        if (!lag.isZero()) LockSupport.parkNanos(lag.toNanos()); // simulated slowness inside the service, not in a test

        String type = e.get("eventType").asText();
        if (type.equals("SettlementCreated")) {
            store.settlementView.put(e.get("settlementId").asText(), new SimStore.Settlement(
                    e.get("settlementId").asText(), e.get("transferId").asText(), e.get("amount").asText(),
                    e.get("currency").asText(), e.path("occurredAt").asText()));
            return;
        }
        SimStore.Transfer view = store.transferView.get(e.get("transferId").asText());
        if (view == null || FINAL.contains(view.status)) return;
        view.status = type.equals("TransferCancelled") ? "CANCELLED" : e.get("status").asText();
        JsonNode reason = e.get("failureReason");
        view.failureReason = reason == null || reason.isNull() ? null : reason.asText();
        view.updatedAt = e.path("occurredAt").asText();
    }
}
