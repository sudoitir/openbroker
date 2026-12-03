package io.github.sudoitir.openbroker.kafka.schema;

import java.util.Objects;
import java.util.Optional;
import java.util.OptionalInt;

/**
 * Which registered schema an encode writes against, and for Protobuf which message.
 *
 * @param version the subject's version to use; empty means the latest one
 * @param messageName the full name of the Protobuf message to write; empty means the first message of the schema. Other
 *     schema types have one root and ignore it.
 */
public record EncodeOptions(OptionalInt version, Optional<String> messageName) {

    public EncodeOptions {
        Objects.requireNonNull(version, "version");
        Objects.requireNonNull(messageName, "messageName");
        if (version.isPresent() && version.getAsInt() < 1) {
            throw new IllegalArgumentException("A version starts at 1.");
        }
    }

    /** The subject's latest version and, for Protobuf, its first message. */
    public static EncodeOptions latest() {
        return new EncodeOptions(OptionalInt.empty(), Optional.empty());
    }

    /** These options, against the named version of the subject. */
    public EncodeOptions withVersion(int version) {
        return new EncodeOptions(OptionalInt.of(version), messageName);
    }

    /** These options, writing the Protobuf message with this full name. */
    public EncodeOptions withMessage(String messageName) {
        return new EncodeOptions(version, Optional.of(Objects.requireNonNull(messageName, "messageName")));
    }
}
