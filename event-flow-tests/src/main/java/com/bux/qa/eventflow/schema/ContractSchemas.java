package com.bux.qa.eventflow.schema;

import com.bux.qa.eventflow.support.Json;
import com.fasterxml.jackson.databind.JsonNode;
import com.networknt.schema.JsonSchema;
import com.networknt.schema.JsonSchemaFactory;
import com.networknt.schema.SchemaLocation;
import com.networknt.schema.SchemaValidatorsConfig;
import com.networknt.schema.SpecVersion;
import com.networknt.schema.ValidationMessage;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Validates payloads against the JSON Schemas in src/main/resources/schemas.
 *
 * Tooling choice: JSON Schema (draft 2020-12) checked with networknt json-schema-validator.
 *  - The schema files are plain JSON, not Java. Any service in any language (and a schema
 *    registry later) can use the same files, so they can become the shared contract.
 *  - They express exactly what the brief asks for: required fields, types, "no unexpected
 *    nulls" (a field is only nullable if the schema says ["string","null"]), plus
 *    additionalProperties:false to catch renamed or extra fields.
 *  - networknt is the most used JSON Schema validator on the JVM, fast, and works on
 *    Jackson trees we already have.
 * Trade-off: the brief's events are JSON, so Avro/Protobuf + Schema Registry would be a
 * bigger change. If BUX moves to a registry, these files map across directly.
 */
public final class ContractSchemas {

    private static final JsonSchemaFactory FACTORY = JsonSchemaFactory.getInstance(SpecVersion.VersionFlag.V202012,
            b -> b.schemaMappers(m -> m.mapPrefix("https://bux.example/schemas/", "classpath:schemas/")));
    private static final SchemaValidatorsConfig CONFIG = SchemaValidatorsConfig.builder()
            .formatAssertionsEnabled(true) // check date-time and uuid formats, not only types
            .build();
    private static final Map<String, JsonSchema> CACHE = new ConcurrentHashMap<>();

    public static JsonSchema event(String eventType) {
        return load("events/" + eventType + ".schema.json");
    }

    public static JsonSchema api(String name) {
        return load("api/" + name + ".schema.json");
    }

    /** Returns every violation, sorted, as readable strings. Empty list means valid. */
    public static List<String> violations(JsonSchema schema, JsonNode payload) {
        return schema.validate(payload).stream().map(ValidationMessage::getMessage).sorted().toList();
    }

    /** Throws with all violations and the payload if it does not match. */
    public static void assertValid(JsonSchema schema, JsonNode payload, String label) {
        List<String> problems = violations(schema, payload);
        if (!problems.isEmpty()) {
            throw new AssertionError(label + " does not match its schema:\n  - " + String.join("\n  - ", problems)
                    + "\nPayload: " + Json.pretty(payload));
        }
    }

    private static JsonSchema load(String path) {
        return CACHE.computeIfAbsent(path, p -> FACTORY.getSchema(SchemaLocation.of("classpath:schemas/" + p), CONFIG));
    }

    private ContractSchemas() {}
}
