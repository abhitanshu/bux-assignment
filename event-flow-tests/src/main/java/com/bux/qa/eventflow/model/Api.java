package com.bux.qa.eventflow.model;

import java.util.List;

/** Typed models for the REST API spec (/api/v1). */
public final class Api {

    public record CreateTransferRequest(String sourceAccountId, String destinationAccountId, String amount,
            String currency, String reference) {}

    public record Account(String accountId, String ownerId, String currency, String balance, String status,
            String createdAt) {}

    public record TransferCreated(String transferId, String status, String sourceAccountId,
            String destinationAccountId, String amount, String currency, String reference, String createdAt) {}

    public record Transfer(String transferId, String status, String sourceAccountId, String destinationAccountId,
            String amount, String currency, String reference, String createdAt, String updatedAt,
            String failureReason) {}

    public record Settlement(String settlementId, String transferId, String amount, String currency,
            String settledAt) {}

    public record Pagination(int page, int pageSize, int totalCount) {}

    public record SettlementPage(List<Settlement> data, Pagination pagination) {}

    private Api() {}
}
