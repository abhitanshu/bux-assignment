package com.bux.qa.eventflow.stepdefs;

import static org.assertj.core.api.Assertions.assertThat;

import com.bux.qa.eventflow.config.ConsumerGroups;
import com.bux.qa.eventflow.config.Topics;
import com.bux.qa.eventflow.events.EventRecorder.Captured;
import com.bux.qa.eventflow.fixtures.EventFlowContext;
import com.bux.qa.eventflow.model.Api.Settlement;
import com.bux.qa.eventflow.model.Api.Transfer;
import com.bux.qa.eventflow.model.Events.EventType;
import com.bux.qa.eventflow.model.Events.SettlementCreated;
import com.bux.qa.eventflow.model.Events.TransferInitiated;
import com.bux.qa.eventflow.model.Events.TransferProcessed;
import com.bux.qa.eventflow.support.Money;
import com.bux.qa.eventflow.support.TestData;
import io.cucumber.java.en.Given;
import io.cucumber.java.en.Then;
import io.cucumber.java.en.When;

/** Steps for a transfer's journey through the API, Kafka and the read model (Suites A and B). */
public class TransferFlowSteps {
    private static final String[] REQUEST_FIELDS = {"sourceAccountId", "destinationAccountId", "amount", "currency", "reference"};

    private final ScenarioState state;

    public TransferFlowSteps(ScenarioState state) {
        this.state = state;
    }

    private EventFlowContext ctx() {
        return state.ctx();
    }

    // ---- Given ------------------------------------------------------------------------------

    @Given("two active EUR accounts")
    public void twoActiveEurAccounts() {
        state.accounts = ctx().actions.givenTwoAccounts();
    }

    @Given("their balances before the transfer are recorded")
    public void theirBalancesAreRecorded() {
        state.sourceBalanceBefore = ctx().actions.balanceOf(state.accounts.sourceAccountId());
        state.destinationBalanceBefore = ctx().actions.balanceOf(state.accounts.destinationAccountId());
    }

    @Given("the Payment Processor fails every transfer from the source account")
    public void processorFailsTransfersFromSource() {
        state.failureReason = TestData.aFailureReason();
        ctx().sim.failTransfersFrom(state.accounts.sourceAccountId(), state.failureReason);
    }

    @Given("the Payment Processor holds every transfer from the source account")
    public void processorHoldsTransfersFromSource() {
        ctx().sim.holdTransfersFrom(state.accounts.sourceAccountId());
    }

    // ---- When -------------------------------------------------------------------------------

    @When("a transfer between them is requested")
    public void aTransferIsRequested() {
        state.request = TestData.aTransferRequest(state.accounts.sourceAccountId(), state.accounts.destinationAccountId());
        state.created = ctx().actions.postTransfer(state.request);
        state.transferId = state.created.transferId();
    }

    @When("the transfer is cancelled")
    public void theTransferIsCancelled() {
        ctx().actions.cancelTransfer(state.transferId);
    }

    // ---- Then: API ----------------------------------------------------------------------------

    @Then("the transfer is accepted as PENDING with the requested details")
    public void acceptedAsPending() {
        assertThat(state.created.status()).isEqualTo("PENDING");
        assertThat(state.created).usingRecursiveComparison().comparingOnlyFields(REQUEST_FIELDS).isEqualTo(state.request);
    }

    @Then("the transfer is shown as {word}")
    public void transferIsShownAs(String status) {
        ctx().actions.waitForTransferStatus(state.transferId, status);
    }

    @Then("the transfer is shown as {word} with no failure reason")
    public void transferIsShownWithNoReason(String status) {
        Transfer transfer = ctx().actions.waitForTransferStatus(state.transferId, status);
        assertThat(transfer.failureReason()).isNull();
        assertThat(transfer.amount()).isEqualTo(state.request.amount());
    }

    @Then("the transfer is shown as {word} with the injected failure reason")
    public void transferIsShownWithInjectedReason(String status) {
        Transfer transfer = ctx().actions.waitForTransferStatus(state.transferId, status);
        assertThat(transfer.failureReason()).isEqualTo(state.failureReason);
    }

    @Then("the settlement can be fetched and matches the transfer")
    public void settlementCanBeFetched() {
        Settlement settlement = ctx().actions.waitForSettlement(state.settlementCreated.settlementId());
        assertThat(settlement.transferId()).isEqualTo(state.transferId);
        assertThat(settlement.amount()).isEqualTo(state.request.amount());
        assertThat(settlement.currency()).isEqualTo(state.request.currency());
    }

    /** Waits for the Read Model Updater to pass the TransferProcessed first, so an empty list is a real answer and not just lag. */
    @Then("no settlement is listed for the transfer")
    public void noSettlementIsListed() {
        ctx().progress.waitUntilConsumed(ConsumerGroups.READ_MODEL_UPDATER, state.processed.record());
        assertThat(ctx().actions.settlementsFor(state.transferId)).isEmpty();
    }

    // ---- Then: balances -------------------------------------------------------------------------

    /** The processor updates the ledger before it publishes and commits, so once it has committed past the command the balances are final. */
    @Then("the source account is debited and the destination account credited by exactly the amount")
    public void moneyMovedExactlyOnce() {
        ctx().progress.waitUntilConsumed(ConsumerGroups.PAYMENT_PROCESSOR, state.initiated.record());
        assertThat(ctx().actions.balanceOf(state.accounts.sourceAccountId()))
                .isEqualTo(Money.subtract(state.sourceBalanceBefore, state.request.amount()));
        assertThat(ctx().actions.balanceOf(state.accounts.destinationAccountId()))
                .isEqualTo(Money.add(state.destinationBalanceBefore, state.request.amount()));
    }

    @Then("neither account balance has changed")
    public void balancesUnchanged() {
        ctx().progress.waitUntilConsumed(ConsumerGroups.PAYMENT_PROCESSOR, state.initiated.record());
        assertThat(ctx().actions.balanceOf(state.accounts.sourceAccountId())).isEqualTo(state.sourceBalanceBefore);
        assertThat(ctx().actions.balanceOf(state.accounts.destinationAccountId())).isEqualTo(state.destinationBalanceBefore);
    }

    // ---- Then: events -----------------------------------------------------------------------------

    @Then("a TransferInitiated event keyed by the transfer id is published with the requested details")
    public void transferInitiatedPublished() {
        state.initiated = ctx().recorder.waitForEvent(
                Topics.TRANSFER_COMMANDS, EventType.TransferInitiated, state.transferId, TransferInitiated.class);
        Report.kafkaMessage("TransferInitiated on " + Topics.TRANSFER_COMMANDS, state.initiated.record());
        assertThat(state.initiated.record().key()).as("keyed by transferId, so a transfer's events stay in order").isEqualTo(state.transferId);
        assertThat(state.initiated.event()).usingRecursiveComparison().comparingOnlyFields(REQUEST_FIELDS).isEqualTo(state.request);
    }

    @Then("a TransferProcessed event with status SETTLED and no failure reason is published")
    public void transferProcessedSettled() {
        TransferProcessed event = waitForTransferProcessed();
        assertThat(event.status()).isEqualTo("SETTLED");
        assertThat(event.failureReason()).isNull();
    }

    /** The schema also enforces "FAILED means failureReason is a string; SETTLED means it is null". */
    @Then("a TransferProcessed event with status FAILED and the injected failure reason is published")
    public void transferProcessedFailed() {
        TransferProcessed event = waitForTransferProcessed();
        assertThat(event.status()).isEqualTo("FAILED");
        assertThat(event.failureReason()).isEqualTo(state.failureReason);
    }

    @Then("a SettlementCreated event is published with the transfer amount and currency")
    public void settlementCreatedPublished() {
        Captured<SettlementCreated> captured = ctx().recorder.waitForEvent(
                Topics.SETTLEMENT_EVENTS, EventType.SettlementCreated, state.transferId, SettlementCreated.class);
        Report.kafkaMessage("SettlementCreated on " + Topics.SETTLEMENT_EVENTS, captured.record());
        SettlementCreated settlementCreated = state.settlementCreated = captured.event();
        assertThat(settlementCreated.amount()).isEqualTo(state.request.amount());
        assertThat(settlementCreated.currency()).isEqualTo(state.request.currency());
    }

    /**
     * Proving absence without a sleep: wait until the Settlement service has committed past the
     * TransferProcessed (it has made its decision), then until the recorder has read the whole
     * settlements topic, then check the event is not there.
     */
    @Then("the Settlement service publishes no SettlementCreated event for the transfer")
    public void noSettlementCreated() {
        ctx().progress.waitUntilConsumed(ConsumerGroups.SETTLEMENT_SERVICE, state.processed.record());
        ctx().recorder.waitUntilCaughtUp(Topics.SETTLEMENT_EVENTS);
        assertThat(ctx().recorder.eventsFor(state.transferId, EventType.SettlementCreated)).isEmpty();
    }

    @Then("a transfer requested afterwards still settles")
    public void aLaterTransferStillSettles() {
        var accounts = ctx().actions.givenTwoAccounts();
        String next = ctx().actions.postTransfer(
                TestData.aTransferRequest(accounts.sourceAccountId(), accounts.destinationAccountId())).transferId();
        ctx().recorder.waitForEvent(Topics.SETTLEMENT_EVENTS, EventType.SettlementCreated, next, Object.class);
        ctx().actions.waitForTransferStatus(next, "SETTLED");
    }

    private TransferProcessed waitForTransferProcessed() {
        Captured<TransferProcessed> processed = ctx().recorder.waitForEvent(
                Topics.TRANSFER_EVENTS, EventType.TransferProcessed, state.transferId, TransferProcessed.class);
        state.processed = processed;
        Report.kafkaMessage("TransferProcessed on " + Topics.TRANSFER_EVENTS, processed.record());
        assertThat(processed.record().key()).isEqualTo(state.transferId);
        if (state.initiated != null) {
            assertThat(processed.event().occurredAt()).isAfterOrEqualTo(state.initiated.event().occurredAt());
        }
        return processed.event();
    }
}
