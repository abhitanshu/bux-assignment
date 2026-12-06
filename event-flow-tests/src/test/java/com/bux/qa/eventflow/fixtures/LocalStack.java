package com.bux.qa.eventflow.fixtures;

import com.bux.qa.eventflow.config.Environment;
import com.bux.qa.eventflow.config.Topics;
import com.bux.qa.eventflow.events.KafkaClients;
import com.bux.qa.simulator.Simulator;
import java.util.List;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.testcontainers.kafka.ConfluentKafkaContainer;

/**
 * Everything the local environment needs, started once per test run and stopped at the end:
 * a real Kafka broker (Testcontainers, or an existing one from KAFKA_BROKERS, e.g. docker
 * compose), the contract topics, and the simulated service.
 */
// Confluent image: the apache/kafka image did not start under Testcontainers 2.0.5 in testing
// (advertised listener error), while the Confluent one is what the Kafka module is built around.
final class LocalStack implements AutoCloseable {
    private static final String KAFKA_IMAGE = System.getenv().getOrDefault("KAFKA_IMAGE", "confluentinc/cp-kafka:7.9.1");

    private final ConfluentKafkaContainer container;
    private final Simulator simulator;
    final List<String> brokers;

    private LocalStack(ConfluentKafkaContainer container, List<String> brokers, Simulator simulator) {
        this.container = container;
        this.brokers = brokers;
        this.simulator = simulator;
    }

    static LocalStack start() {
        ConfluentKafkaContainer container = null;
        try {
            List<String> brokers;
            String existing = System.getenv("KAFKA_BROKERS");
            if (existing != null && !existing.isBlank()) {
                brokers = List.of(existing.split(","));
            } else {
                container = new ConfluentKafkaContainer(KAFKA_IMAGE);
                container.start();
                brokers = List.of(container.getBootstrapServers());
            }
            createTopics(brokers);
            return new LocalStack(container, brokers, Simulator.start(brokers, 0));
        } catch (Exception e) {
            if (container != null) container.stop();
            throw new IllegalStateException("Could not start the local stack (is Docker running?)", e);
        }
    }

    Environment applyTo(Environment env) {
        return env.withLocalStack(simulator.apiBaseUrl(), brokers);
    }

    /** All topics have one partition, as the contract states. */
    private static void createTopics(List<String> brokers) throws Exception {
        try (Admin admin = KafkaClients.admin(brokers)) {
            var existing = admin.listTopics().names().get();
            var missing = Topics.all().stream().filter(t -> !existing.contains(t)).map(t -> new NewTopic(t, 1, (short) 1)).toList();
            admin.createTopics(missing).all().get();
        }
    }

    @Override
    public void close() {
        simulator.close();
        if (container != null) container.stop();
    }
}
