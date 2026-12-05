package com.bux.qa.eventflow.support;

import com.bux.qa.eventflow.model.Api.CreateTransferRequest;
import com.bux.qa.eventflow.model.Events.TransferInitiated;
import java.math.BigDecimal;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;

/**
 * Test data builders. Every call returns fresh, unique ids, so tests never share data and
 * can run in any order or in parallel. Override only what the test cares about.
 */
public final class TestData {

    public static String uniqueId(String prefix) {
        return prefix + "-" + UUID.randomUUID();
    }

    /** A random amount between 1.00 and 50.00, always with 2 decimal places. */
    public static String anAmount() {
        return Money.format(BigDecimal.valueOf(ThreadLocalRandom.current().nextLong(100, 5_001), 2));
    }

    public static String aFailureReason() {
        return "PAYMENT_RAIL_REJECTED:" + UUID.randomUUID().toString().substring(0, 8);
    }

    public record AccountSeed(String accountId, String ownerId, String currency, String balance, String status) {
        public AccountSeed withBalance(String newBalance) {
            return new AccountSeed(accountId, ownerId, currency, newBalance, status);
        }
    }

    public static AccountSeed anActiveEurAccount() {
        return new AccountSeed(uniqueId("acc"), uniqueId("user"), "EUR", "100.00", "ACTIVE");
    }

    public static CreateTransferRequest aTransferRequest(String sourceAccountId, String destinationAccountId) {
        return new CreateTransferRequest(sourceAccountId, destinationAccountId, anAmount(), "EUR",
                "qa-" + UUID.randomUUID().toString().substring(0, 8));
    }

    /** A valid TransferInitiated built from scratch, for publishing straight onto Kafka. */
    public static TransferInitiated aTransferInitiatedEvent() {
        return new TransferInitiated(UUID.randomUUID(), "TransferInitiated", OffsetDateTime.now(ZoneOffset.UTC),
                uniqueId("trf"), uniqueId("acc"), uniqueId("acc"), anAmount(), "EUR", null);
    }

    private TestData() {}
}
