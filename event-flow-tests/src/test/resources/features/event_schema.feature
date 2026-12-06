@suite-c @requires-simulator-controls @requires-publish-to-service-topics
Feature: Events match the contract schema
  Every consumer in this flow trusts the payload it reads. A producer that renames a field,
  sends the amount as a number or leaves a field null breaks consumers silently, and on a
  single partition a message that crashes a consumer stops every transfer behind it.

  The contract is JSON Schema (draft 2020-12) in src/main/resources/schemas.

  Rule: Every event the services publish matches its JSON Schema

    Background:
      Given two active EUR accounts

    Scenario: TransferInitiated matches its schema
      When a transfer between them is requested
      Then the TransferInitiated event on the commands topic matches its JSON Schema and is keyed by the transfer id

    Scenario: TransferProcessed for a settled transfer matches its schema
      When a transfer between them is requested
      Then the TransferProcessed event on the transfer events topic matches its JSON Schema and is keyed by the transfer id
      And the event has status SETTLED

    Scenario: TransferProcessed for a failed transfer matches its schema
      Given the Payment Processor fails every transfer from the source account
      When a transfer between them is requested
      Then the TransferProcessed event on the transfer events topic matches its JSON Schema and is keyed by the transfer id
      And the event has status FAILED

    Scenario: TransferCancelled matches its schema
      Given the Payment Processor holds every transfer from the source account
      When a transfer between them is requested
      And the transfer is cancelled
      Then the TransferCancelled event on the transfer events topic matches its JSON Schema and is keyed by the transfer id
      And the transfer is shown as CANCELLED

    Scenario: SettlementCreated matches its schema
      When a transfer between them is requested
      Then the SettlementCreated event on the settlement events topic matches its JSON Schema and is keyed by the transfer id

  Rule: The schemas reject broken payloads, so a pass means something

    Field values are JSON literals: "text" is a string, 25.5 a number, null is null,
    and (missing) removes the field.

    Scenario Outline: A broken <event> is rejected: <rule>
      Given a valid <event> payload
      When its "<field>" field is changed to <value>
      Then the <event> schema rejects it

      Examples:
        | rule                          | event             | field           | value             |
        | required field missing        | TransferInitiated | amount          | (missing)         |
        | amount as a JSON number       | TransferInitiated | amount          | 25.5              |
        | amount with 3 decimals        | TransferInitiated | amount          | "1.005"           |
        | unexpected null               | TransferInitiated | sourceAccountId | null              |
        | field not in the contract     | TransferInitiated | userId          | "u-1"             |
        | eventId is not a UUID         | TransferInitiated | eventId         | "123"             |
        | occurredAt is not a date-time | TransferInitiated | occurredAt      | "yesterday"       |
        | currency not ISO 4217         | TransferInitiated | currency        | "euro"            |
        | wrong eventType               | TransferInitiated | eventType       | "TransferCreated" |
        | SETTLED with a reason         | TransferProcessed | failureReason   | "oops"            |
        | unknown status                | TransferProcessed | status          | "DONE"            |
        | settlementId missing          | SettlementCreated | settlementId    | (missing)         |

    Scenario: A broken TransferProcessed is rejected: FAILED without a reason
      Given a valid TransferProcessed payload
      When its "status" field is changed to "FAILED"
      And its "failureReason" field is changed to null
      Then the TransferProcessed schema rejects it

  Rule: Malformed events are dead-lettered and do not block the next transfer

    Scenario Outline: The Payment Processor survives a TransferInitiated where <problem>
      Given a valid TransferInitiated payload
      And its "<field>" field is changed to <value>
      When it is published to the commands topic
      Then the Payment Processor commits past it
      And nothing is published to the transfer events topic for that transfer
      And the Payment Processor dead-letters the exact message with a reason
      And a transfer requested afterwards still settles

      Examples:
        | problem                            | field           | value     |
        | required field 'amount' is missing | amount          | (missing) |
        | amount is sent as a JSON number    | amount          | 25.5      |
        | amount has 3 decimal places        | amount          | "1.005"   |
        | sourceAccountId is null            | sourceAccountId | null      |

    Scenario: The Payment Processor survives a message that is not JSON
      Given a message for a new transfer that is not JSON
      When it is published to the commands topic
      Then the Payment Processor commits past it
      And nothing is published to the transfer events topic for that transfer
      And the Payment Processor dead-letters the exact message with a reason
      And a transfer requested afterwards still settles

    Scenario: A malformed TransferProcessed is dead-lettered by both consumers and settles nothing
      Given a valid TransferProcessed payload
      And its "status" field is changed to (missing)
      And its "failureReason" field is changed to (missing)
      When it is published to the transfer events topic
      Then the Settlement service commits past it
      And the Read Model Updater commits past it
      And nothing is published to the settlement events topic for that transfer
      And the Settlement service dead-letters the exact message with a reason
      And the Read Model Updater dead-letters the exact message with a reason
      And a transfer requested afterwards still settles
