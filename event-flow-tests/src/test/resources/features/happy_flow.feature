@suite-a
Feature: A transfer settles end to end
  A transfer request travels REST command -> Kafka event -> consumers -> read model.
  Every asynchronous step waits for a condition, never a fixed delay, and every event
  and API response is checked against its JSON Schema, not only "it arrived".

  Scenario: A transfer between two active EUR accounts settles and moves the money exactly once
    Given two active EUR accounts
    And their balances before the transfer are recorded
    When a transfer between them is requested
    Then the transfer is accepted as PENDING with the requested details
    And a TransferInitiated event keyed by the transfer id is published with the requested details
    And a TransferProcessed event with status SETTLED and no failure reason is published
    And the transfer is shown as SETTLED with no failure reason
    And a SettlementCreated event is published with the transfer amount and currency
    And the settlement can be fetched and matches the transfer
    And the source account is debited and the destination account credited by exactly the amount
