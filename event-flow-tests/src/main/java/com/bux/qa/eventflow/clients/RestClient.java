package com.bux.qa.eventflow.clients;

import com.bux.qa.eventflow.support.Json;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.NullNode;
import io.restassured.builder.RequestSpecBuilder;
import io.restassured.config.HttpClientConfig;
import io.restassured.config.ObjectMapperConfig;
import io.restassured.config.RestAssuredConfig;
import io.restassured.http.ContentType;
import io.restassured.response.Response;
import java.net.URI;

/**
 * Shared RestAssured setup. Requests never fail on 4xx/5xx by themselves: the status code is
 * what the steps assert on. Bodies are (de)serialised with the same strict Jackson mapper as
 * the rest of the framework.
 */
public final class RestClient {
    private static final RestAssuredConfig CONFIG = RestAssuredConfig.config()
            .objectMapperConfig(ObjectMapperConfig.objectMapperConfig().jackson2ObjectMapperFactory((type, charset) -> Json.MAPPER))
            .httpClient(HttpClientConfig.httpClientConfig()
                    .setParam("http.connection.timeout", 5_000)
                    .setParam("http.socket.timeout", 10_000));

    /** A request spec for a base URL that may carry a path, e.g. {@code http://localhost:8080/api/v1}. */
    public static RequestSpecBuilder spec(String baseUrl) {
        URI uri = URI.create(baseUrl);
        return new RequestSpecBuilder()
                .setConfig(CONFIG)
                .setBaseUri(uri.getScheme() + "://" + uri.getHost())
                .setPort(uri.getPort() == -1 ? ("https".equals(uri.getScheme()) ? 443 : 80) : uri.getPort())
                .setBasePath(uri.getPath() == null ? "" : uri.getPath())
                .setAccept(ContentType.JSON);
    }

    /** The response body as a JSON tree (NullNode when empty), ready for schema validation. */
    public static JsonNode json(Response response) {
        String text = response.asString();
        if (text == null || text.isBlank()) return NullNode.instance;
        try {
            return Json.MAPPER.readTree(text);
        } catch (Exception e) {
            throw new AssertionError("Response body is not JSON (HTTP " + response.statusCode() + "): " + text, e);
        }
    }

    private RestClient() {}
}
