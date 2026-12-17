package io.github.sudoitir.openbroker.kafka.connect;

import java.util.Objects;

/**
 * A connector setting as it may leave the driver. A secret is {@link Masked} and carries nothing; a reference to a
 * config provider ({@code ${file:/path:key}}) is kept as written because it is not the secret.
 */
public sealed interface ConfigValue {

    /** A value that is not a secret. */
    record Plain(String value) implements ConfigValue {
        public Plain {
            Objects.requireNonNull(value, "value");
        }
    }

    /** A secret. Whether two masked values are equal is told by {@link ConfigChange}, never by the value. */
    record Masked() implements ConfigValue {}

    /** A reference to a config provider, as written. */
    record Reference(String text) implements ConfigValue {
        public Reference {
            Objects.requireNonNull(text, "text");
        }
    }
}
