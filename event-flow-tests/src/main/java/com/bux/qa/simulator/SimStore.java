package com.bux.qa.simulator;

import java.math.BigDecimal;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/** In-memory stand-ins for the service databases. */
final class SimStore {
    static final class Account {
        String accountId, ownerId, currency, status, createdAt;
        BigDecimal balance;
    }

    static final class Transfer {
        String transferId, status, sourceAccountId, destinationAccountId, amount, currency, reference,
                createdAt, updatedAt, failureReason;

        Transfer copy() {
            Transfer t = new Transfer();
            t.transferId = transferId; t.status = status; t.sourceAccountId = sourceAccountId;
            t.destinationAccountId = destinationAccountId; t.amount = amount; t.currency = currency;
            t.reference = reference; t.createdAt = createdAt; t.updatedAt = updatedAt; t.failureReason = failureReason;
            return t;
        }
    }

    record Settlement(String settlementId, String transferId, String amount, String currency, String settledAt) {}

    record IdempotentResponse(String fingerprint, int status, Object body) {}

    /** Ledger, owned by the Payment Processor. GET /accounts reads it. */
    final Map<String, Account> accounts = new ConcurrentHashMap<>();
    /** Write-side transfer details (the Settlement service needs amount/currency; TransferProcessed has none). */
    final Map<String, Transfer> transferLedger = new ConcurrentHashMap<>();
    /** Query-side read model behind GET /transfers. */
    final Map<String, Transfer> transferView = new ConcurrentHashMap<>();
    final Map<String, Settlement> settlementView = new ConcurrentHashMap<>();
    final Map<String, IdempotentResponse> idempotencyKeys = new ConcurrentHashMap<>();
    /** Fault injection: source account -> failure reason the Payment Processor reports. */
    final Map<String, String> faults = new ConcurrentHashMap<>();
    /** Source accounts whose transfers the Payment Processor parks (stay PENDING). */
    final Set<String> holds = ConcurrentHashMap.newKeySet();
}
