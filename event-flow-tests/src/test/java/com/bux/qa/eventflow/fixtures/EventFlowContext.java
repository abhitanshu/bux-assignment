package com.bux.qa.eventflow.fixtures;

import com.bux.qa.eventflow.clients.CashTransferApi;
import com.bux.qa.eventflow.clients.SimulatorControl;
import com.bux.qa.eventflow.config.Environment;
import com.bux.qa.eventflow.config.Topics;
import com.bux.qa.eventflow.events.ConsumerProgress;
import com.bux.qa.eventflow.events.EventPublisher;
import com.bux.qa.eventflow.events.EventRecorder;
import com.bux.qa.eventflow.support.Waits;

/** Everything the steps need: created once per test run (see {@link TestRun}) and closed at the end. */
public final class EventFlowContext implements AutoCloseable {
    public final Environment env;
    public final Waits waits;
    public final CashTransferApi api;
    public final SimulatorControl sim;
    public final EventRecorder recorder;
    public final EventPublisher publisher;
    public final ConsumerProgress progress;
    public final Actions actions;

    EventFlowContext(Environment env) {
        this.env = env;
        this.waits = new Waits(env.asyncStepTimeout(), env.pollInterval());
        this.api = new CashTransferApi(env.apiBaseUrl(), env.apiToken());
        this.sim = new SimulatorControl(env.apiBaseUrl());
        this.recorder = new EventRecorder(env.kafkaBrokers(), Topics.all(), waits).start();
        this.publisher = new EventPublisher(env.kafkaBrokers());
        this.progress = new ConsumerProgress(env.kafkaBrokers(), waits);
        this.actions = new Actions(this);
    }

    @Override
    public void close() {
        recorder.close();
        publisher.close();
        progress.close();
    }
}
