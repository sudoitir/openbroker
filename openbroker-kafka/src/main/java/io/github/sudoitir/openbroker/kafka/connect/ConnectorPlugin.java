package io.github.sudoitir.openbroker.kafka.connect;

import java.util.Objects;

/** A connector class the Connect cluster has installed. */
public record ConnectorPlugin(String className, ConnectorType type, String version) {

    public ConnectorPlugin {
        Objects.requireNonNull(className, "className");
        Objects.requireNonNull(type, "type");
        Objects.requireNonNull(version, "version");
    }
}
