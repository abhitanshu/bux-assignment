package com.bux.qa.simulator;

import java.time.Duration;
import java.util.List;
import org.apache.kafka.clients.producer.KafkaProducer;

/**
 * Starts the whole simulated Cash &amp; Transfer service against a real Kafka broker:
 * the REST API plus the three consumer services, each in its own consumer group.
 */
public final class Simulator implements AutoCloseable {
    private final KafkaProducer<String, String> apiProducer;
    private final List<ConsumerService> services;
    private final ApiServer api;

    private Simulator(KafkaProducer<String, String> apiProducer, List<ConsumerService> services, ApiServer api) {
        this.apiProducer = apiProducer;
        this.services = services;
        this.api = api;
    }

    public static Simulator start(List<String> brokers, int port) throws Exception {
        SimStore store = new SimStore();
        Duration lag = Duration.ofMillis(Long.parseLong(System.getenv().getOrDefault("READ_MODEL_LAG_MS", "0")));
        List<ConsumerService> services = List.of(
                new PaymentProcessor(brokers, store),
                new SettlementService(brokers, store),
                new ReadModelUpdater(brokers, store, lag));
        for (ConsumerService s : services) s.start();
        KafkaProducer<String, String> producer = ConsumerService.producer(brokers, "api");
        return new Simulator(producer, services, new ApiServer(store, producer, port));
    }

    public String apiBaseUrl() {
        return api.baseUrl();
    }

    @Override
    public void close() {
        api.close();
        services.forEach(ConsumerService::close);
        apiProducer.close();
    }
}
