package com.bux.qa.eventflow.config;

import java.io.IOException;
import java.io.InputStream;
import java.time.Duration;
import java.util.List;
import java.util.Properties;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * A named test environment, loaded from {@code environments/<name>.properties}.
 * Pick one with {@code -Dtest.env=dev} or {@code TEST_ENV=dev} (default: local).
 * Values may use {@code ${ENV_VAR:default}} so secrets and hosts come from the shell or CI.
 */
public record Environment(
        String name,
        boolean startLocalStack,
        String apiBaseUrl,
        List<String> kafkaBrokers,
        String apiToken,
        boolean simulatorControls,
        boolean publishToServiceTopics,
        String fixedSourceAccountId,
        String fixedDestinationAccountId,
        Duration asyncStepTimeout,
        Duration pollInterval) {

    private static final Pattern PLACEHOLDER = Pattern.compile("\\$\\{([A-Z0-9_]+):([^}]*)}");

    public static Environment current() {
        String name = System.getProperty("test.env", System.getenv().getOrDefault("TEST_ENV", "local"));
        return load(name);
    }

    public static Environment load(String name) {
        Properties p = new Properties();
        try (InputStream in = Environment.class.getResourceAsStream("/environments/" + name + ".properties")) {
            if (in == null) throw new IllegalArgumentException("Unknown environment '" + name + "'. Use local, dev or beta.");
            p.load(in);
        } catch (IOException e) {
            throw new IllegalStateException(e);
        }
        String brokers = resolve(p.getProperty("kafkaBrokers", ""));
        return new Environment(
                name,
                Boolean.parseBoolean(p.getProperty("startLocalStack")),
                resolve(p.getProperty("apiBaseUrl", "")),
                brokers.isBlank() ? List.of() : List.of(brokers.split(",")),
                resolve(p.getProperty("apiToken", "")),
                Boolean.parseBoolean(p.getProperty("capabilities.simulatorControls")),
                Boolean.parseBoolean(p.getProperty("capabilities.publishToServiceTopics")),
                resolve(p.getProperty("fixedAccounts.source", "")),
                resolve(p.getProperty("fixedAccounts.destination", "")),
                Duration.parse(p.getProperty("timeouts.asyncStep")),
                Duration.parse(p.getProperty("timeouts.pollInterval")));
    }

    /** Same environment, with the URLs of a locally started stack filled in. */
    public Environment withLocalStack(String apiBaseUrl, List<String> kafkaBrokers) {
        return new Environment(name, startLocalStack, apiBaseUrl, kafkaBrokers, apiToken, simulatorControls,
                publishToServiceTopics, fixedSourceAccountId, fixedDestinationAccountId, asyncStepTimeout, pollInterval);
    }

    private static String resolve(String value) {
        Matcher m = PLACEHOLDER.matcher(value);
        StringBuilder out = new StringBuilder();
        while (m.find()) {
            m.appendReplacement(out, Matcher.quoteReplacement(System.getenv().getOrDefault(m.group(1), m.group(2))));
        }
        return m.appendTail(out).toString();
    }
}
