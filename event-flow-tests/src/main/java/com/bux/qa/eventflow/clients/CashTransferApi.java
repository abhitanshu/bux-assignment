package com.bux.qa.eventflow.clients;

import static io.restassured.RestAssured.given;

import com.bux.qa.eventflow.model.Api.CreateTransferRequest;
import io.restassured.http.ContentType;
import io.restassured.response.Response;
import io.restassured.specification.RequestSpecification;
import java.util.Map;

/**
 * RestAssured client for the Cash & Transfer API (/api/v1): one method per endpoint in the spec.
 * Methods return the raw response; steps check the status and validate the body against the schema.
 */
public class CashTransferApi {
    private final RequestSpecification spec;

    public CashTransferApi(String baseUrl, String token) {
        this.spec = RestClient.spec(baseUrl).addHeader("Authorization", "Bearer " + token).build();
    }

    public Response getAccount(String accountId) {
        return given(spec).pathParam("accountId", accountId).get("/accounts/{accountId}");
    }

    public Response createTransfer(CreateTransferRequest request) {
        return given(spec).contentType(ContentType.JSON).body(request).post("/transfers");
    }

    public Response createTransfer(CreateTransferRequest request, String idempotencyKey) {
        return given(spec).contentType(ContentType.JSON).header("Idempotency-Key", idempotencyKey).body(request).post("/transfers");
    }

    public Response getTransfer(String transferId) {
        return given(spec).pathParam("transferId", transferId).get("/transfers/{transferId}");
    }

    public Response cancelTransfer(String transferId) {
        return given(spec).pathParam("transferId", transferId).post("/transfers/{transferId}/cancel");
    }

    public Response listTransfers(Map<String, String> query) {
        return given(spec).queryParams(query).get("/transfers");
    }

    public Response getSettlement(String settlementId) {
        return given(spec).pathParam("settlementId", settlementId).get("/settlements/{settlementId}");
    }

    /** Query keys: from, to, page, pageSize. */
    public Response listSettlements(Map<String, String> query) {
        return given(spec).queryParams(query).get("/settlements");
    }
}
