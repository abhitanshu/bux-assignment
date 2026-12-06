package com.bux.qa.eventflow.stepdefs;

import com.bux.qa.eventflow.events.EventRecorder.Captured;
import com.bux.qa.eventflow.events.RecordedEvent;
import com.bux.qa.eventflow.events.TopicPosition;
import com.bux.qa.eventflow.fixtures.Actions.Accounts;
import com.bux.qa.eventflow.fixtures.EventFlowContext;
import com.bux.qa.eventflow.fixtures.TestRun;
import com.bux.qa.eventflow.model.Api.CreateTransferRequest;
import com.bux.qa.eventflow.model.Api.TransferCreated;
import com.bux.qa.eventflow.model.Events.SettlementCreated;
import com.bux.qa.eventflow.model.Events.TransferInitiated;
import com.bux.qa.eventflow.model.Events.TransferProcessed;
import com.fasterxml.jackson.databind.node.ObjectNode;

/**
 * What one scenario has done so far. PicoContainer creates a fresh instance per scenario and
 * injects it into every step class, so steps can hand data to each other without statics.
 */
public class ScenarioState {
    // Flow through the API
    public Accounts accounts;
    public String sourceBalanceBefore;
    public String destinationBalanceBefore;
    public CreateTransferRequest request;
    public TransferCreated created;
    public String transferId;
    public String failureReason;

    // Events seen on Kafka
    public Captured<TransferInitiated> initiated;
    public Captured<TransferProcessed> processed;
    public SettlementCreated settlementCreated;
    public RecordedEvent lastEvent;

    // A payload built (and maybe broken) by the scenario, and where it landed when published
    public ObjectNode payload;
    public String raw;
    public TopicPosition published;

    /** The run-wide clients, recorder and environment. */
    public EventFlowContext ctx() {
        return TestRun.context();
    }
}
