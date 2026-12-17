package io.github.sudoitir.openbroker.kafka.connect;

import java.util.Locale;

/** What Connect reports for a connector or a task. A state this driver does not know reads {@link #UNKNOWN}. */
public enum ConnectorState {
    UNASSIGNED,
    RUNNING,
    PAUSED,
    STOPPED,
    FAILED,
    RESTARTING,
    UNKNOWN;

    static ConnectorState of(String raw) {
        if (raw == null) {
            return UNKNOWN;
        }
        try {
            return valueOf(raw.toUpperCase(Locale.ROOT));
        } catch (IllegalArgumentException _) {
            return UNKNOWN;
        }
    }
}
