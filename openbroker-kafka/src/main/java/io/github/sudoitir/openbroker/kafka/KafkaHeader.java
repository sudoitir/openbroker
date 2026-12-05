package io.github.sudoitir.openbroker.kafka;

import io.github.sudoitir.openbroker.messaging.Blob;
import java.util.Objects;
import org.jspecify.annotations.Nullable;

/**
 * One header of a Kafka record, exactly as the record holds it. A record may repeat a name, and a
 * value may be any bytes or null. A message read from Kafka carries its record's headers, in order,
 * in the {@code kafka} extension under {@code headers}.
 *
 * @param name the header name
 * @param value the header value; null when the record's header has none
 */
public record KafkaHeader(String name, @Nullable Blob value) {

    public KafkaHeader {
        Objects.requireNonNull(name, "name");
    }
}
