package com.bux.qa.eventflow.config;

/** Consumer group ids of the services under test, used to check how far each one has read. */
public final class ConsumerGroups {
    public static final String PAYMENT_PROCESSOR = "payment-processor";
    public static final String SETTLEMENT_SERVICE = "settlement-service";
    public static final String READ_MODEL_UPDATER = "read-model-updater";

    private ConsumerGroups() {}
}
