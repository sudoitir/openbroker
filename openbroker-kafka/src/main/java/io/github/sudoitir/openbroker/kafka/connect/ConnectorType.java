package io.github.sudoitir.openbroker.kafka.connect;

import java.util.Locale;

/** Whether a connector reads into Kafka, writes out of it, or says neither. */
public enum ConnectorType {
    SOURCE,
    SINK,
    UNKNOWN;

    static ConnectorType of(String raw) {
        if (raw == null) {
            return UNKNOWN;
        }
        return switch (raw.toLowerCase(Locale.ROOT)) {
            case "source" -> SOURCE;
            case "sink" -> SINK;
            default -> UNKNOWN;
        };
    }
}
