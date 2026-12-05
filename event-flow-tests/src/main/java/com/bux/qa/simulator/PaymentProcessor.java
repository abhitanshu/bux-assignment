package com.bux.qa.simulator;

import com.fasterxml.jackson.databind.JsonNode;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Consumes TransferInitiated from bux.transfers.commands, moves the money in the ledger, and
 * publishes TransferProcessed (SETTLED or FAILED) to bux.transfers.events.
 * Processes each transferId at most once (a redelivered command does not move money twice).
 */
final class PaymentProcessor extends ConsumerService {
    private static final String AMOUNT = "^[0-9]+(\\.[0-9]{1,2})?$";
    private final SimStore store;
    private final Set<String> processed = ConcurrentHashMap.newKeySet();

    PaymentProcessor(List<String> brokers, SimStore store) {
        super(brokers, "payment-processor", List.of("bux.transfers.commands"));
        this.store = store;
    }

    @Override
    protected Optional<String> problemWith(JsonNode e) {
        if (!"TransferInitiated".equals(e.path("eventType").asText())) return Optional.of("unexpected eventType");
        Optional<String> missing = require(e, "eventId", "transferId", "sourceAccountId", "destinationAccountId", "amount", "currency");
        if (missing.isPresent()) return missing;
        if (!e.get("amount").asText().matches(AMOUNT)) return Optional.of("amount is not a decimal string");
        return Optional.empty();
    }

    @Override
    protected void handle(JsonNode e) {
        String transferId = e.get("transferId").asText();
        String source = e.get("sourceAccountId").asText();
        if (store.holds.contains(source)) {
            log.info("Holding {} (left PENDING)", transferId);
            return;
        }
        if (!processed.add(transferId)) {
            log.info("Duplicate TransferInitiated for {}, ignored", transferId);
            return;
        }
        SimStore.Account from = store.accounts.get(source);
        SimStore.Account to = store.accounts.get(e.get("destinationAccountId").asText());
        BigDecimal amount = new BigDecimal(e.get("amount").asText());

        String failureReason = store.faults.get(source);
        if (failureReason == null && (from == null || to == null)) failureReason = "ACCOUNT_NOT_FOUND";
        if (failureReason == null && from.balance.compareTo(amount) < 0) failureReason = "INSUFFICIENT_FUNDS";
        if (failureReason == null) {
            synchronized (store.accounts) {
                from.balance = from.balance.subtract(amount);
                to.balance = to.balance.add(amount);
            }
        }

        Map<String, Object> out = new LinkedHashMap<>();
        out.put("eventId", UUID.randomUUID().toString());
        out.put("eventType", "TransferProcessed");
        out.put("occurredAt", Instant.now().toString());
        out.put("transferId", transferId);
        out.put("status", failureReason == null ? "SETTLED" : "FAILED");
        out.put("failureReason", failureReason);
        publish("bux.transfers.events", transferId, out);
    }
}
