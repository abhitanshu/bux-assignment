package com.bux.qa.eventflow.fixtures;

import com.bux.qa.eventflow.config.Environment;

/**
 * One environment and one {@link EventFlowContext} for the whole Cucumber run. Locally this
 * starts Kafka and the simulator on first use; {@link #stop()} runs from an AfterAll hook.
 * The context is safe to share between scenarios running in parallel: the recorder keeps
 * events in concurrent collections, and every scenario owns its own ids.
 */
public final class TestRun {
    private static EventFlowContext context;
    private static LocalStack stack;
    private static RuntimeException startFailure;

    public static synchronized EventFlowContext context() {
        if (startFailure != null) throw startFailure;
        if (context == null) {
            try {
                Environment env = Environment.current();
                if (env.startLocalStack()) {
                    stack = LocalStack.start();
                    env = stack.applyTo(env);
                }
                context = new EventFlowContext(env);
            } catch (RuntimeException e) {
                startFailure = e; // fail every scenario fast instead of retrying a broken start
                throw e;
            }
        }
        return context;
    }

    /** The environment in use, if the run has started one. */
    public static synchronized java.util.Optional<Environment> runningEnvironment() {
        return java.util.Optional.ofNullable(context).map(c -> c.env);
    }

    public static synchronized void stop() {
        if (context != null) context.close();
        if (stack != null) stack.close();
        context = null;
        stack = null;
    }

    private TestRun() {}
}
