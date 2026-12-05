/**
 * A stand-in for the BUX Cash &amp; Transfer service, running against a REAL Kafka broker.
 *
 * It deliberately does not import anything from com.bux.qa.eventflow (the test framework):
 * if it shared the test schemas or models, a mistake in a schema would be copied into the
 * "service" and the tests could never catch it.
 */
package com.bux.qa.simulator;
