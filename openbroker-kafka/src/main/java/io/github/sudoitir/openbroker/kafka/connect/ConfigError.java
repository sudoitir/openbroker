package io.github.sudoitir.openbroker.kafka.connect;

import java.util.Objects;

/** What Connect's validation says about one setting. An empty key is about the connector as a whole. */
public record ConfigError(String key, String message) {

    public ConfigError {
        Objects.requireNonNull(key, "key");
        Objects.requireNonNull(message, "message");
    }
}
