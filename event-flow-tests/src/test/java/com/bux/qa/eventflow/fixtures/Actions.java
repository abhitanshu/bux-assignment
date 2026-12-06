package com.bux.qa.eventflow.fixtures;

import com.bux.qa.eventflow.clients.RestClient;
import com.bux.qa.eventflow.model.Api.Account;
import com.bux.qa.eventflow.model.Api.CreateTransferRequest;
import com.bux.qa.eventflow.model.Api.Settlement;
import com.bux.qa.eventflow.model.Api.SettlementPage;
import com.bux.qa.eventflow.model.Api.Transfer;
import com.bux.qa.eventflow.model.Api.TransferCreated;
import com.bux.qa.eventflow.schema.ContractSchemas;
import com.bux.qa.eventflow.support.Json;
import com.bux.qa.eventflow.support.TestData;
import com.fasterxml.jackson.databind.JsonNode;
import io.restassured.response.Response;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * Reusable actions behind the Cucumber steps. Each does one thing and checks the contract
 * (status code + JSON Schema) on the way, so step definitions stay one or two lines.
 */
public final class Actions {
    private final EventFlowContext ctx;

    Actions(EventFlowContext ctx) {
        this.ctx = ctx;
    }

    public record Accounts(String sourceAccountId, String destinationAccountId) {}

    /** Two fresh ACTIVE EUR accounts: source with 100.00, destination with 0.00. Seeded locally, pre-provisioned on dev/beta. */
    public Accounts givenTwoAccounts() {
        if (!ctx.env.simulatorControls()) {
            if (ctx.env.fixedSourceAccountId().isBlank()) throw new IllegalStateException("Set test account ids for " + ctx.env.name() + " (see README)");
            return new Accounts(ctx.env.fixedSourceAccountId(), ctx.env.fixedDestinationAccountId());
        }
        var source = TestData.anActiveEurAccount();
        var destination = TestData.anActiveEurAccount().withBalance("0.00");
        ctx.sim.seedAccount(source);
        ctx.sim.seedAccount(destination);
        return new Accounts(source.accountId(), destination.accountId());
    }

    public TransferCreated postTransfer(CreateTransferRequest request) {
        Response res = ctx.api.createTransfer(request);
        res.then().log().ifValidationFails().statusCode(201);
        return validated(res, "TransferCreated", "POST /transfers response", TransferCreated.class);
    }

    public void cancelTransfer(String transferId) {
        ctx.api.cancelTransfer(transferId).then().log().ifValidationFails().statusCode(200);
    }

    /** Polls GET /transfers/{id} until the read model shows the expected status. */
    public Transfer waitForTransferStatus(String transferId, String status) {
        return ctx.waits.until("GET /transfers/" + transferId + " to show " + status, () -> {
            Response res = ctx.api.getTransfer(transferId);
            if (res.statusCode() != 200) return Optional.empty();
            Transfer t = validated(res, "Transfer", "GET /transfers/{id} response", Transfer.class);
            if (!t.status().equals(status)) throw new AssertionError("status is " + t.status());
            return Optional.of(t);
        });
    }

    /** Polls GET /settlements/{id} until it exists. */
    public Settlement waitForSettlement(String settlementId) {
        return ctx.waits.until("GET /settlements/" + settlementId, () -> {
            Response res = ctx.api.getSettlement(settlementId);
            if (res.statusCode() != 200) return Optional.empty();
            return Optional.of(validated(res, "Settlement", "GET /settlements/{id} response", Settlement.class));
        });
    }

    public String balanceOf(String accountId) {
        Response res = ctx.api.getAccount(accountId);
        res.then().log().ifValidationFails().statusCode(200);
        return validated(res, "Account", "GET /accounts/{id} response", Account.class).balance();
    }

    /**
     * Every settlement since yesterday for one transfer, across all pages of GET /settlements.
     * The API has no transferId filter (raised in Part 3), so we page through.
     */
    public List<Settlement> settlementsFor(String transferId) {
        List<Settlement> found = new ArrayList<>();
        String from = LocalDate.now(ZoneOffset.UTC).minusDays(1).toString();
        for (int page = 1; ; page++) {
            Response res = ctx.api.listSettlements(Map.of("from", from, "page", String.valueOf(page), "pageSize", "100"));
            res.then().log().ifValidationFails().statusCode(200);
            SettlementPage body = validated(res, "SettlementPage", "GET /settlements response", SettlementPage.class);
            body.data().stream().filter(s -> s.transferId().equals(transferId)).forEach(found::add);
            if ((long) page * body.pagination().pageSize() >= body.pagination().totalCount()) return found;
        }
    }

    private static <T> T validated(Response res, String schema, String label, Class<T> type) {
        JsonNode body = RestClient.json(res);
        ContractSchemas.assertValid(ContractSchemas.api(schema), body, label);
        return Json.read(body, type);
    }
}
