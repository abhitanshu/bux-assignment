package com.bux.qa.eventflow.clients;

import static io.restassured.RestAssured.given;

import com.bux.qa.eventflow.support.TestData.AccountSeed;
import io.restassured.http.ContentType;
import io.restassured.specification.RequestSpecification;
import java.util.Map;

/**
 * The simulator's test-only control routes (/__sim/...). They do not exist on a real BUX
 * environment, which is why scenarios that need them are skipped on dev and beta. In a real
 * squad setup the same job is done by a test-data service or seeded fixtures.
 */
public class SimulatorControl {
    private final RequestSpecification spec;

    public SimulatorControl(String apiBaseUrl) {
        this.spec = RestClient.spec(apiBaseUrl.replaceFirst("/api/v1$", "")).setContentType(ContentType.JSON).build();
    }

    public void seedAccount(AccountSeed account) {
        post("/__sim/accounts", account);
    }

    /** The Payment Processor fails every transfer from this source account with this reason. */
    public void failTransfersFrom(String sourceAccountId, String failureReason) {
        post("/__sim/faults", Map.of("sourceAccountId", sourceAccountId, "failureReason", failureReason));
    }

    /** The Payment Processor parks transfers from this account (leaves them PENDING), so they can be cancelled. */
    public void holdTransfersFrom(String sourceAccountId) {
        post("/__sim/holds", Map.of("sourceAccountId", sourceAccountId));
    }

    private void post(String path, Object body) {
        given(spec).body(body).post(path).then().log().ifValidationFails().statusCode(201);
    }
}
