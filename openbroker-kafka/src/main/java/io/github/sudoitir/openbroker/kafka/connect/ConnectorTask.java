package io.github.sudoitir.openbroker.kafka.connect;

import java.util.Objects;
import java.util.Optional;

/** One task of a connector. */
public record ConnectorTask(int id, ConnectorState state, String worker, Optional<Trace> trace) {

    public ConnectorTask {
        Objects.requireNonNull(state, "state");
        Objects.requireNonNull(worker, "worker");
        Objects.requireNonNull(trace, "trace");
    }
}
