package com.bux.qa.eventflow.events;

import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

/** Kafka client factories with the settings the framework relies on. */
public final class KafkaClients {

    /** Idempotent producer, acks=all: the test harness itself must never create duplicates. */
    public static KafkaProducer<String, String> producer(List<String> brokers, String clientId) {
        Properties p = base(brokers, clientId);
        p.putAll(Map.of(
                ProducerConfig.ACKS_CONFIG, "all",
                ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true",
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName(),
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName()));
        return new KafkaProducer<>(p);
    }

    /** Consumer with no group: the recorder assigns partitions itself and never commits. */
    public static KafkaConsumer<String, String> groupLessConsumer(List<String> brokers) {
        Properties p = base(brokers, "qa-recorder-" + UUID.randomUUID());
        p.putAll(Map.of(
                ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false",
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName(),
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName()));
        return new KafkaConsumer<>(p);
    }

    public static Admin admin(List<String> brokers) {
        return Admin.create(base(brokers, "qa-admin-" + UUID.randomUUID()));
    }

    private static Properties base(List<String> brokers, String clientId) {
        Properties p = new Properties();
        p.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, String.join(",", brokers));
        p.put(AdminClientConfig.CLIENT_ID_CONFIG, clientId);
        return p;
    }

    private KafkaClients() {}
}
