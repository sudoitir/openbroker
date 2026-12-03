package io.github.sudoitir.openbroker.kafka.schema;

import java.util.Arrays;
import java.util.Objects;
import java.util.Optional;

/**
 * A record framed against a schema the registry already held.
 *
 * @param bytes the framed payload: a magic byte, the schema id, then the payload. Copied on the way in and out.
 * @param schemaId the registry's id of the schema the record was written with
 * @param subject the subject the schema was read from
 * @param version the subject's version the schema was read at
 * @param type the kind of schema
 * @param messageName the full name of the Protobuf message written, empty for the other types
 * @param validated whether the record was checked against the schema before it was framed. Avro and Protobuf are
 *     checked by writing them; JSON Schema is checked by validating.
 */
public record Encoded(
        byte[] bytes,
        int schemaId,
        String subject,
        int version,
        SchemaType type,
        Optional<String> messageName,
        boolean validated) {

    public Encoded {
        Objects.requireNonNull(bytes, "bytes");
        Objects.requireNonNull(subject, "subject");
        Objects.requireNonNull(type, "type");
        Objects.requireNonNull(messageName, "messageName");
        bytes = bytes.clone();
    }

    @Override
    public byte[] bytes() {
        return bytes.clone();
    }

    @Override
    public boolean equals(Object other) {
        return other instanceof Encoded that
                && Arrays.equals(bytes, that.bytes)
                && schemaId == that.schemaId
                && subject.equals(that.subject)
                && version == that.version
                && type == that.type
                && messageName.equals(that.messageName)
                && validated == that.validated;
    }

    @Override
    public int hashCode() {
        return Objects.hash(Arrays.hashCode(bytes), schemaId, subject, version, type, messageName, validated);
    }

    /** The payload is never printed. */
    @Override
    public String toString() {
        return "Encoded[subject=" + subject + ", version=" + version + ", schemaId=" + schemaId + ", type=" + type
                + ", bytes=" + bytes.length + "]";
    }
}
