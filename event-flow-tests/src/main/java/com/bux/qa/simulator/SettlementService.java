package com.bux.qa.simulator;

import com.fasterxml.jackson.databind.JsonNode;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Consumes TransferProcessed and, for SETTLED, publishes SettlementCreated. TransferProcessed
 * carries no amount or currency (a contract gap, Part 3), so the service looks the transfer up.
 * One settlement per transferId.
 */
final class SettlementService extends ConsumerService {
    private final SimStore store;
    private final Set<String> settled = ConcurrentHashMap.newKeySet();

    SettlementService(List<String> brokers, SimStore store) {
        super(brokers, "settlement-service", List.of("bux.transfers.events"));
        this.store = store;
    }

    @Override
    protected Optional<String> problemWith(JsonNode e) {
        if (!"TransferProcessed".equals(e.path("eventType").asText())) return Optional.empty(); // not ours; skipped in handle
        Optional<String> missing = require(e, "eventId", "transferId", "status");
        if (missing.isPresent()) return missing;
        String status = e.get("status").asText();
        if (!status.equals("SETTLED") && !status.equals("FAILED")) return Optional.of("unknown status " + status);
        return Optional.empty();
    }

    @Override
    protected void handle(JsonNode e) {
        if (!"TransferProcessed".equals(e.path("eventType").asText()) || !"SETTLED".equals(e.get("status").asText())) return;
        String transferId = e.get("transferId").asText();
        SimStore.Transfer transfer = store.transferLedger.get(transferId);
        if (transfer == null) throw new IllegalStateException("unknown transfer " + transferId);
        if (!settled.add(transferId)) {
            log.info("Duplicate TransferProcessed for {}, already settled", transferId);
            return;
        }
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("eventId", UUID.randomUUID().toString());
        out.put("eventType", "SettlementCreated");
        out.put("occurredAt", Instant.now().toString());
        out.put("settlementId", "stl-" + UUID.randomUUID());
        out.put("transferId", transferId);
        out.put("amount", transfer.amount);
        out.put("currency", transfer.currency);
        publish("bux.settlements.events", transferId, out);
    }
}
