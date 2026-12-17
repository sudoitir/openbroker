package io.github.sudoitir.openbroker.kafka.connect;

import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.TreeMap;

/**
 * A connector as Connect reports it. Every secret in {@code config} is masked.
 *
 * @param plugin the connector class
 * @param worker the worker the connector itself runs on
 * @param trace why the connector failed, when it did
 * @param tasks the connector's tasks; empty when Connect has not started any
 * @param config every setting, by key, in key order
 * @param topics the topics the connector reads or writes, as Connect has seen it use them
 * @param topicsNote why {@code topics} is empty when it cannot be known, such as a Connect that does not track them
 * @param etag changes with the connector's settings (not its secrets) and its state
 */
public record Connector(
        String name,
        ConnectorType type,
        String plugin,
        ConnectorState state,
        String worker,
        Optional<Trace> trace,
        List<ConnectorTask> tasks,
        Map<String, ConfigValue> config,
        List<String> topics,
        Optional<String> topicsNote,
        String etag) {

    public Connector {
        Objects.requireNonNull(name, "name");
        Objects.requireNonNull(type, "type");
        Objects.requireNonNull(plugin, "plugin");
        Objects.requireNonNull(state, "state");
        Objects.requireNonNull(worker, "worker");
        Objects.requireNonNull(trace, "trace");
        tasks = List.copyOf(tasks);
        config = Collections.unmodifiableMap(new TreeMap<>(config));
        topics = List.copyOf(topics);
        Objects.requireNonNull(topicsNote, "topicsNote");
        Objects.requireNonNull(etag, "etag");
    }
}
