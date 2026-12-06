package com.bux.qa.eventflow.stepdefs;

import com.bux.qa.eventflow.config.Environment;
import com.bux.qa.eventflow.events.RecordedEvent;
import com.bux.qa.eventflow.support.Json;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.qameta.allure.Allure;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.stream.Collectors;

/**
 * Puts what the tests saw into the Allure report: Kafka messages as attachments on the step
 * that checked them, and the run's environment and failure categories on the overview page.
 * HTTP calls are attached separately by the AllureRestAssured filter (see Hooks).
 */
final class Report {

    /** A Kafka message with where it sat on the topic, its key and headers, and its payload. */
    static void kafkaMessage(String title, RecordedEvent record) {
        ObjectNode view = Json.MAPPER.createObjectNode()
                .put("topic", record.topic())
                .put("partition", record.partition())
                .put("offset", record.offset())
                .put("key", record.key());
        view.set("headers", Json.tree(record.headers()));
        if (record.body().isPresent()) view.set("value", record.body().get());
        else view.put("value", record.raw());
        Allure.addAttachment(title, "application/json", Json.pretty(view), ".json");
    }

    /** A payload the scenario built or published itself. */
    static void payload(String title, String raw) {
        boolean json = Json.parse(raw).isPresent();
        Allure.addAttachment(title, json ? "application/json" : "text/plain",
                json ? Json.pretty(Json.parse(raw).get()) : raw, json ? ".json" : ".txt");
    }

    /** environment.properties and categories.json, read by the report generator at the end of the run. */
    static void writeRunInfo(Environment env) {
        Path results = Path.of(System.getProperty("allure.results.directory", "target/allure-results"));
        try {
            Files.createDirectories(results);
            Map<String, String> info = new LinkedHashMap<>();
            info.put("Environment", env.name());
            info.put("API", env.apiBaseUrl());
            info.put("Kafka", String.join(",", env.kafkaBrokers()));
            info.put("Async step timeout", env.asyncStepTimeout().toSeconds() + " s");
            info.put("Java", System.getProperty("java.version"));
            info.put("OS", System.getProperty("os.name"));
            String properties = info.entrySet().stream()
                    .map(e -> e.getKey().replace(" ", "\\ ") + "=" + e.getValue())
                    .collect(Collectors.joining("\n"));
            Files.writeString(results.resolve("environment.properties"), properties, StandardCharsets.UTF_8);
            try (InputStream categories = Report.class.getResourceAsStream("/allure/categories.json")) {
                if (categories != null) Files.copy(categories, results.resolve("categories.json"), StandardCopyOption.REPLACE_EXISTING);
            }
        } catch (IOException e) {
            throw new UncheckedIOException("Could not write Allure run info", e);
        }
    }

    private Report() {}
}
