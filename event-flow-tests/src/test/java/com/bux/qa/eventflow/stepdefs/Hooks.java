package com.bux.qa.eventflow.stepdefs;

import com.bux.qa.eventflow.config.Environment;
import com.bux.qa.eventflow.fixtures.TestRun;
import io.cucumber.java.AfterAll;
import io.cucumber.java.Before;
import io.cucumber.java.BeforeAll;
import io.qameta.allure.restassured.AllureRestAssured;
import io.restassured.RestAssured;
import io.cucumber.java.Scenario;
import java.util.List;
import java.util.Map;
import java.util.function.Predicate;
import org.opentest4j.TestAbortedException;

public class Hooks {

    /** Tags a scenario can carry to say what the environment must offer, e.g. BETA never allows publishing to topics. */
    private static final Map<String, Predicate<Environment>> CAPABILITIES = Map.of(
            "@requires-simulator-controls", Environment::simulatorControls,
            "@requires-publish-to-service-topics", Environment::publishToServiceTopics);

    /** Every HTTP call made during a step is attached to that step in the Allure report. */
    @BeforeAll
    public static void attachHttpCallsToReport() {
        RestAssured.filters(new AllureRestAssured()
                .setRequestAttachmentName("HTTP request")
                .setResponseAttachmentName("HTTP response"));
    }

    /** Skips (not fails) scenarios the current environment cannot run. */
    @Before(order = 0)
    public void skipWhenEnvironmentLacksCapability(Scenario scenario) {
        Environment env = Environment.current();
        List<String> missing = scenario.getSourceTagNames().stream()
                .filter(CAPABILITIES::containsKey)
                .filter(tag -> !CAPABILITIES.get(tag).test(env))
                .sorted()
                .toList();
        if (!missing.isEmpty()) throw new TestAbortedException("environment " + env.name() + " lacks " + missing);
    }

    @AfterAll
    public static void stopEnvironment() {
        TestRun.runningEnvironment().ifPresent(Report::writeRunInfo);
        TestRun.stop();
    }
}
