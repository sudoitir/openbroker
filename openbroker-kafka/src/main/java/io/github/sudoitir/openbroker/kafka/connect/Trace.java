package io.github.sudoitir.openbroker.kafka.connect;

import java.util.Objects;

/** A failure's stack trace as Connect reports it, scrubbed of secrets and cut when it is very long. */
public record Trace(String text, boolean truncated) {

    public Trace {
        Objects.requireNonNull(text, "text");
    }
}
