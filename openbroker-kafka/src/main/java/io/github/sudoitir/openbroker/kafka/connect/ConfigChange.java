package io.github.sudoitir.openbroker.kafka.connect;

import java.util.Objects;
import java.util.Optional;

/** One setting a change touches. A masked value shows no content, only whether it is set, changed or unchanged. */
public record ConfigChange(String key, Optional<ConfigValue> before, Optional<ConfigValue> after, Kind kind) {

    public enum Kind {
        ADDED,
        REMOVED,
        CHANGED,
        UNCHANGED
    }

    public ConfigChange {
        Objects.requireNonNull(key, "key");
        Objects.requireNonNull(before, "before");
        Objects.requireNonNull(after, "after");
        Objects.requireNonNull(kind, "kind");
    }
}
