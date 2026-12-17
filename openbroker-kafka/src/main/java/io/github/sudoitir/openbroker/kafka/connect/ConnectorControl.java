package io.github.sudoitir.openbroker.kafka.connect;

/** What to do to a connector that is not a change of its settings. */
public sealed interface ConnectorControl {

    /** Stops the connector's tasks processing, keeping their resources. */
    record Pause() implements ConnectorControl {}

    /** Lets a paused connector's tasks process again. */
    record Resume() implements ConnectorControl {}

    /**
     * Restarts the connector.
     *
     * @param includeTasks also restart its tasks
     * @param onlyFailed restart only the instances that have failed
     */
    record Restart(boolean includeTasks, boolean onlyFailed) implements ConnectorControl {}
}
