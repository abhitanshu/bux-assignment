package com.bux.qa.simulator;

import java.util.List;
import java.util.Properties;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;

/**
 * Runs the simulator on its own, e.g. to try it with Postman or curl:
 *   docker compose up -d
 *   mvn -q compile exec:java
 */
public final class SimulatorMain {
    public static void main(String[] args) throws Exception {
        List<String> brokers = List.of(System.getenv().getOrDefault("KAFKA_BROKERS", "localhost:9092").split(","));
        int port = Integer.parseInt(System.getenv().getOrDefault("PORT", "8080"));
        Properties p = new Properties();
        p.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, String.join(",", brokers));
        try (Admin admin = Admin.create(p)) {
            var existing = admin.listTopics().names().get();
            var missing = List.of("bux.transfers.commands", "bux.transfers.events", "bux.settlements.events",
                    "bux.dlq.payment-processor", "bux.dlq.settlement-service", "bux.dlq.read-model-updater")
                    .stream().filter(t -> !existing.contains(t)).map(t -> new NewTopic(t, 1, (short) 1)).toList();
            admin.createTopics(missing).all().get();
        }
        Simulator sim = Simulator.start(brokers, port);
        Runtime.getRuntime().addShutdownHook(new Thread(sim::close));
        System.out.println("Simulated Cash & Transfer API on " + sim.apiBaseUrl() + " (Kafka: " + String.join(",", brokers) + ")");
        Thread.currentThread().join();
    }
}
