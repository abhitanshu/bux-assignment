package com.bux.qa.eventflow.stepdefs;

import static org.assertj.core.api.Assertions.assertThat;

import com.bux.qa.eventflow.config.Topics;
import com.bux.qa.eventflow.events.RecordedEvent;
import com.bux.qa.eventflow.fixtures.EventFlowContext;
import com.bux.qa.eventflow.model.Events.EventType;
import com.bux.qa.eventflow.schema.ContractSchemas;
import com.bux.qa.eventflow.support.Json;
import com.bux.qa.eventflow.support.TestData;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.cucumber.java.en.Given;
import io.qameta.allure.Allure;
import io.cucumber.java.en.Then;
import io.cucumber.java.en.When;
import java.util.UUID;

/**
 * Steps for Suite C: events match the contract schema.
 *
 * Tooling: JSON Schema (draft 2020-12) files in src/main/resources/schemas, checked with the
 * networknt json-schema-validator. Plain JSON files rather than Java classes, so every
 * service (and later a schema registry) can share the same contract. See ContractSchemas.
 */
public class ContractSteps {
    /** Written in a feature file to remove a field instead of setting it. */
    private static final String MISSING = "(missing)";

    private final ScenarioState state;

    public ContractSteps(ScenarioState state) {
        this.state = state;
    }

    private EventFlowContext ctx() {
        return state.ctx();
    }

    // ---- Published events conform to their schema -------------------------------------------

    /**
     * waitForEvent already fails on any schema violation; the explicit check spells out what is
     * asserted: required fields present, right types and formats, nulls only where the contract
     * allows them, and no fields the contract does not define.
     */
    @Then("the {event} event on the {topic} topic matches its JSON Schema and is keyed by the transfer id")
    public void eventMatchesSchema(EventType type, String topic) {
        RecordedEvent record = ctx().recorder.waitForEvent(topic, type, state.transferId, Object.class).record();
        Report.kafkaMessage(type + " on " + topic, record);
        assertThat(ContractSchemas.violations(ContractSchemas.event(type.name()), record.body().orElseThrow())).isEmpty();
        assertThat(record.key()).as("keyed by transferId").isEqualTo(state.transferId);
        state.lastEvent = record;
    }

    @Then("the event has status {word}")
    public void eventHasStatus(String status) {
        assertThat(state.lastEvent.field("status")).hasValue(status);
    }

    // ---- Building and breaking payloads ---------------------------------------------------------

    @Given("a valid {event} payload")
    public void aValidPayload(EventType type) {
        state.payload = validSample(type);
        state.transferId = state.payload.get("transferId").asText();
        assertThat(ContractSchemas.violations(ContractSchemas.event(type.name()), state.payload))
                .as("the valid sample passes its schema").isEmpty();
    }

    /** {@code value} is a JSON literal ("text", 25.5, null) or (missing) to remove the field. */
    @When("its {string} field is changed to {}")
    public void fieldIsChangedTo(String field, String value) {
        if (MISSING.equals(value.trim())) {
            state.payload.remove(field);
        } else {
            state.payload.set(field, literal(value));
        }
    }

    @Given("a message for a new transfer that is not JSON")
    public void aMessageThatIsNotJson() {
        state.transferId = TestData.uniqueId("trf");
        state.raw = "{not json: " + state.transferId;
    }

    @Then("the {event} schema rejects it")
    public void schemaRejectsIt(EventType type) {
        Report.payload("Broken " + type + " payload", Json.write(state.payload));
        var violations = ContractSchemas.violations(ContractSchemas.event(type.name()), state.payload);
        Allure.addAttachment("Schema violations", String.join("\n", violations));
        assertThat(violations).isNotEmpty();
    }

    // ---- Malformed events are handled gracefully ------------------------------------------------

    /** Published with the transfer id as key, so the message can be found again on the dead-letter topic. */
    @When("it is published to the {topic} topic")
    public void itIsPublished(String topic) {
        if (state.raw == null) state.raw = Json.write(state.payload);
        Report.payload("Published to " + topic + " (key " + state.transferId + ")", state.raw);
        state.published = ctx().publisher.publishRaw(topic, state.transferId, state.raw);
    }

    /** The consumer handled it (committed past it) instead of crashing or retrying forever. */
    @Then("the {consumer} commits past it")
    public void consumerCommitsPastIt(String consumerGroup) {
        ctx().progress.waitUntilConsumed(consumerGroup, state.published);
    }

    @Then("nothing is published to the {topic} topic for that transfer")
    public void nothingPublishedDownstream(String topic) {
        ctx().recorder.waitUntilCaughtUp(topic);
        assertThat(ctx().recorder.eventsFor(state.transferId, topic)).isEmpty();
    }

    /** The exact bytes, with a reason, so someone can inspect and replay it. */
    @Then("the {consumer} dead-letters the exact message with a reason")
    public void consumerDeadLettersIt(String consumerGroup) {
        RecordedEvent dead = ctx().recorder.waitForMessage(
                Topics.deadLetterFor(consumerGroup), state.transferId);
        Report.kafkaMessage("Dead-lettered on " + Topics.deadLetterFor(consumerGroup), dead);
        assertThat(dead.raw()).isEqualTo(state.raw);
        assertThat(dead.headers()).containsKey("dlq-reason").containsKey("dlq-source");
    }

    // ---- helpers ----------------------------------------------------------------------------

    private static JsonNode literal(String value) {
        try {
            return Json.MAPPER.readTree(value);
        } catch (Exception e) {
            throw new IllegalArgumentException("Not a JSON literal: " + value + " (quote strings, e.g. \"1.005\")", e);
        }
    }

    private static ObjectNode validSample(EventType type) {
        ObjectNode e = (ObjectNode) Json.tree(TestData.aTransferInitiatedEvent());
        return switch (type) {
            case TransferInitiated -> e;
            case TransferProcessed -> Json.MAPPER.createObjectNode()
                    .put("eventId", UUID.randomUUID().toString()).put("eventType", "TransferProcessed")
                    .put("occurredAt", e.get("occurredAt").asText()).put("transferId", e.get("transferId").asText())
                    .put("status", "SETTLED").putNull("failureReason");
            case SettlementCreated -> Json.MAPPER.createObjectNode()
                    .put("eventId", UUID.randomUUID().toString()).put("eventType", "SettlementCreated")
                    .put("occurredAt", e.get("occurredAt").asText()).put("settlementId", "stl-" + UUID.randomUUID())
                    .put("transferId", e.get("transferId").asText()).put("amount", "10.00").put("currency", "EUR");
            case TransferCancelled -> throw new IllegalArgumentException("No sample for " + type);
        };
    }
}
