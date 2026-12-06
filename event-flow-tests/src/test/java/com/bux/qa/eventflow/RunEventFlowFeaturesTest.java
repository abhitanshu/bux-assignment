package com.bux.qa.eventflow;

import static io.cucumber.junit.platform.engine.Constants.GLUE_PROPERTY_NAME;

import org.junit.platform.suite.api.ConfigurationParameter;
import org.junit.platform.suite.api.IncludeEngines;
import org.junit.platform.suite.api.SelectPackages;
import org.junit.platform.suite.api.Suite;

/**
 * Runs every feature in src/test/resources/features on the JUnit Platform, so `mvn test` and
 * IDEs pick them up. Reporting, parallelism and tag filters live in junit-platform.properties;
 * pick scenarios with e.g. {@code -Dcucumber.filter.tags="@suite-c"}.
 */
@Suite
@IncludeEngines("cucumber")
@SelectPackages("features")
@ConfigurationParameter(key = GLUE_PROPERTY_NAME, value = "com.bux.qa.eventflow.stepdefs")
public class RunEventFlowFeaturesTest {}
