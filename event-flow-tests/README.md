# BUX Cash & Transfer: event flow tests

Automated tests for the Cash & Transfer service. They follow a transfer all the way through:

```
POST /transfers  →  Kafka events  →  services that consume them  →  GET endpoints show the result
```

The tests are written in plain English with **Cucumber** (see `src/test/resources/features/`), call the API with **RestAssured**, and run against a **real Kafka** in Docker. There is no BUX backend here, so a small simulated service stands in for it.

---

## Run the tests

**You need:** Java 21, Maven 3.8 or newer, and Docker Desktop (started).

**1. Go to the project folder.** All commands in this README are run from `event-flow-tests`, not from the repository root.

```
cd event-flow-tests
```

**2. Run everything.**

```
mvn test
```

That's it. This starts Kafka in Docker, starts the simulated service, runs all 26 scenarios, and cleans up. The first run takes a couple of minutes because Docker downloads Kafka; after that a run takes about 20 seconds.

**3. Open the report.**

```
mvn allure:serve
```

This builds an [Allure](https://allurereport.org/) report and opens it in your browser. To get a file you can keep or share instead, run `mvn allure:report` and open `target/site/allure-maven-plugin/index.html` (a single file, works offline).

The report shows:
- **Overview**: pass/fail totals, the environment the run used, and failures grouped by cause (contract broken, timed out, wrong HTTP status, and so on).
- **Behaviors**: every feature and scenario, step by step, as written in the feature files.
- **Each step's evidence**: the HTTP requests and responses it made, and the Kafka messages it checked (topic, key, offset, headers and payload).
- **Timeline**: which scenarios ran in parallel, and how long each took.

### Run only part of it

Each feature file has a tag. Pass it with `-Dgroups`:

| To run | Command |
|---|---|
| Happy flow (`happy_flow.feature`) | `mvn test -Dgroups=suite-a` |
| Failure flow (`failure_flow.feature`) | `mvn test -Dgroups=suite-b` |
| Event schema checks (`event_schema.feature`) | `mvn test -Dgroups=suite-c` |
| Two of them | `mvn test -Dgroups="suite-a \| suite-b"` |

### Optional: keep Kafka running between runs

By default every run starts and stops its own Kafka. To skip that wait, start Kafka once and point the tests at it.

PowerShell:

```powershell
docker compose up -d
$env:KAFKA_BROKERS="localhost:9092"
mvn test
```

Git Bash / macOS / Linux:

```bash
docker compose up -d
KAFKA_BROKERS=localhost:9092 mvn test
```

Stop it afterwards with `docker compose down`.

---

## What the tests check

There are three feature files, one per suite.

**Suite A: a transfer settles** ([happy_flow.feature](src/test/resources/features/happy_flow.feature))
A transfer is requested, processed and settled. Every step along the way is checked: the API response, each Kafka event, the GET endpoints, and that the money moved exactly once.

**Suite B: a transfer fails** ([failure_flow.feature](src/test/resources/features/failure_flow.feature))
The payment processor is told to reject the transfer. The tests check that the failure reason shows up in the event and in the API, that **no** settlement is created, and that no money moved.

**Suite C: events match the contract** ([event_schema.feature](src/test/resources/features/event_schema.feature))
Every consumer trusts the events it reads, so one renamed field or an amount sent as a number can break them silently. This suite checks three things:

1. Every event the services publish matches its JSON Schema.
2. The schemas really reject broken events (13 examples), so a pass in point 1 means something.
3. A broken event does not crash a service: it is moved to a dead-letter topic, and the next transfer still goes through.

To check the tests catch real problems, I broke the simulated service on purpose eight times. The tests caught all eight (details at the end).

---

## How it works

**The simulated service.** The code in `src/main/java/com/bux/qa/simulator` plays the part of the BUX backend. Kafka is real; only the services are simulated.

| Simulated part | What it does |
|---|---|
| REST API | Accepts `POST /transfers`, publishes `TransferInitiated`, serves the GET endpoints |
| Payment Processor | Moves the money, publishes `TransferProcessed` (SETTLED or FAILED) |
| Settlement service | Publishes `SettlementCreated` for settled transfers |
| Read Model Updater | Keeps the data behind the GET endpoints up to date |

The tests only talk to it over HTTP and Kafka, exactly as they would talk to a real environment.

**No fixed waits.** Kafka is asynchronous, so a test never sleeps for a set time. It checks again and again until what it expects is true (or a 15-second timeout passes), then moves on immediately. To prove something did *not* happen, such as "no settlement was created", it first waits until the service has finished with the message, then checks.

**Independent scenarios.** Every scenario creates its own accounts and transfer, so scenarios run in parallel and in any order.

---

## Continuous integration

GitHub Actions runs every feature on each pull request and on every push to `main` or a `dev/...` branch that changes this project. It can also be started by hand from the **Actions** tab. The workflow is [.github/workflows/event-flow-tests.yml](../.github/workflows/event-flow-tests.yml) at the repository root.

Each run shows a pass/fail table on its summary page, and attaches the full Allure report as the **allure-report** artifact: download it and open `index.html`. A failing scenario fails the run, so it can block merging a pull request once it is made a required check in the repository's branch protection settings.

---

## Running against dev or beta

By default the tests run locally. Pick another environment with `-Dtest.env=dev` or `-Dtest.env=beta`. The settings are in `src/main/resources/environments/`, and the URLs and tokens come from environment variables (`DEV_API_URL`, `DEV_KAFKA_BROKERS`, `DEV_API_TOKEN`, `DEV_SOURCE_ACCOUNT_ID`, `DEV_DESTINATION_ACCOUNT_ID`, and the same with `BETA_`). The host names in those files are placeholders.

Only the happy flow runs there. Suites B and C need to inject failures or publish broken events, which only the simulator allows (and on beta, real money moves). Those scenarios are **skipped**, not failed.

---

## Troubleshooting

| Problem | Fix |
|---|---|
| `no configuration file provided: not found` from `docker compose` | You are in the wrong folder. `cd event-flow-tests` first. |
| `Could not start the local stack` | Docker Desktop is not running. Start it and try again. |
| `PKIX path building failed` or `unable to find valid certification path` | Something on your network (antivirus, company proxy) inspects HTTPS and Java does not trust it. Tell Java to use the Windows certificates. PowerShell: `$env:MAVEN_OPTS="-Djavax.net.ssl.trustStoreType=Windows-ROOT"`, then run `mvn test` again. |
| `mvn allure:serve` or `allure:report` fails to download | The first time, Maven downloads the Allure report tool. Same certificate fix as above. |
| Kafka image cannot be downloaded | Start Kafka with `docker compose up -d` and run with `KAFKA_BROKERS` set (see above). |

To see what the simulated services are doing, set `org.slf4j.simpleLogger.log.sim=info` in `src/test/resources/simplelogger.properties`.

---

## Design notes

<details>
<summary><b>Why these tools</b></summary>

- **Java 21**: the BUX backend is Java/Kotlin, so backend engineers can read and extend the tests, and they can share the service's build and CI.
- **Cucumber**: scenarios read as the business flow they check, so product and QA can review coverage without reading Java. It runs on the JUnit Platform, so Maven, CI and IDEs run it like any other test.
- **RestAssured**: the standard REST testing library on the JVM. When a status check fails, it logs the full request and response.
- **Testcontainers**: a real Kafka per run with one command, the same on a laptop and in GitHub Actions.
- **Awaitility**: all waiting for asynchronous results goes through it.
- **JSON Schema (draft 2020-12) with the networknt validator**: the schemas are plain JSON files, not Java classes, so any service in any language (or a schema registry later) can share them as the contract. They enforce required fields, formats, "no unexpected nulls", and no extra fields.

</details>

<details>
<summary><b>How the waiting works, in detail</b></summary>

Three helpers do all the waiting:

1. **`Waits`** (`support/Waits.java`) retries a check until it passes or times out. On timeout the error says what it was waiting for and what it last saw.
2. **`EventRecorder`** (`events/EventRecorder.java`) reads every topic without joining a consumer group and keeps every message, so tests can wait for the event they expect and check it against its schema.
3. **`ConsumerProgress`** (`events/ConsumerProgress.java`) reads a service's committed offset from Kafka. Once a service has committed past a message, anything it was going to publish for it is already on the topic. That is how the tests prove something did **not** happen.

The timeout is 15 seconds locally and longer on dev and beta. One Kafka, simulator and recorder serve the whole run (`fixtures/TestRun.java`); each scenario gets a fresh `ScenarioState` for passing data between steps.

</details>

<details>
<summary><b>Do the tests catch real bugs?</b></summary>

I broke the simulator on purpose eight times. The tests caught all eight:

| Bug introduced | Caught by |
|---|---|
| Settlement service also settles FAILED transfers | Suite B |
| Read model drops the failure reason | Suite B |
| API publishes the amount as a JSON number | Suites A, B, C |
| SETTLED event carries a failure reason | Suites A, C |
| SettlementCreated gains a field not in the contract | Suites A, C |
| Payment Processor stops checking the amount format | Suite C (3 decimal places case) |
| Bad messages dropped silently instead of dead-lettered | Suite C |
| A message that is not JSON crashes the consumer | Suite C |

The sixth was **not** caught at first: Suite C had no "3 decimal places" case, so I added one. Results were also stable over repeated runs and with the read model slowed down by 1.5 seconds (`READ_MODEL_LAG_MS=1500`).

</details>

<details>
<summary><b>Assumptions</b></summary>

- Money is sent as a decimal **string** (`"25.50"`), never a JSON number. The spec only says "decimal".
- Events are keyed by `transferId`. All topics have one partition, as the contract says.
- Consumers commit offsets only after handling a message, and publish their output before committing.
- A bad message goes to a dead-letter topic per consumer group (`bux.dlq.<consumer-group>`). The contract does not define one.
- The API writes the PENDING row in the read model itself, because the Read Model Updater never sees `TransferInitiated` (it is on the commands topic).
- The Settlement service looks up amount and currency, because `TransferProcessed` does not carry them.

The last three are gaps in the spec, raised in Part 3.

The simulator has three test-only routes that a real environment would not: `POST /__sim/accounts` (create an account), `POST /__sim/faults` (make transfers from an account fail) and `POST /__sim/holds` (keep transfers PENDING so they can be cancelled). The simulator deliberately does not use the test schemas or models, so a mistake in a schema cannot be copied into the "service".

</details>

<details>
<summary><b>Project structure</b></summary>

```
src/main/java/com/bux/qa/
  eventflow/config/     environments (local, dev, beta), topic and consumer group names
  eventflow/model/      typed event and API records
  eventflow/schema/     JSON Schema validation
  eventflow/clients/    RestAssured clients for the API and the simulator's test routes
  eventflow/events/     Kafka publisher, event recorder, consumer progress
  eventflow/support/    waits, test data, JSON and money helpers
  simulator/            the simulated Cash & Transfer service
src/main/resources/
  schemas/              JSON Schemas for the 4 events and the API responses
  environments/         local, dev, beta settings
src/test/java/com/bux/qa/eventflow/
  RunEventFlowFeaturesTest   runs the feature files
  fixtures/             starts Kafka + simulator once per run, shared actions
  stepdefs/             the Java behind each Gherkin step, plus what goes into the report
src/test/resources/
  features/             the three feature files
  allure/               how failures are grouped in the report
```

</details>

<details>
<summary><b>What I would add with more time</b></summary>

- Consumer idempotency: deliver the same event twice and check there is one result, including a crash before commit (Part 1, scenario 3).
- Cancel racing with processing (Part 1, scenario 2), and out-of-order events for the read model (scenario 5).
- A schema registry with compatibility checks, so a breaking schema change fails the producer's build before it reaches Kafka.
- Contract tests (e.g. Pact for messages) so producers and consumers check each other in their own pipelines.
- Replay from the dead-letter topic, and a test that a replayed message is processed once.

</details>
