@suite-b @requires-simulator-controls
Feature: Transfer processing fails
  The Payment Processor rejects a transfer. This needs the simulator's fault injection,
  so it is skipped on dev and beta.

  Scenario: A failed transfer carries its reason, creates no settlement and moves no money
    Given two active EUR accounts
    And their balances before the transfer are recorded
    And the Payment Processor fails every transfer from the source account
    When a transfer between them is requested
    Then a TransferInitiated event keyed by the transfer id is published with the requested details
    And a TransferProcessed event with status FAILED and the injected failure reason is published
    And the transfer is shown as FAILED with the injected failure reason
    And the Settlement service publishes no SettlementCreated event for the transfer
    And no settlement is listed for the transfer
    And neither account balance has changed
