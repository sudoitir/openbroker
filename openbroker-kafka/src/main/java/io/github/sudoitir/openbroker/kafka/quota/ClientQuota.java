package io.github.sudoitir.openbroker.kafka.quota;

import java.util.Collections;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;

/**
 * The limits set for one entity, by Kafka's own key ({@code producer_byte_rate}, {@code consumer_byte_rate},
 * {@code request_percentage}, {@code controller_mutation_rate}, {@code connection_creation_rate}).
 */
public record ClientQuota(QuotaEntity entity, Map<String, Double> limits) {

    public ClientQuota {
        Objects.requireNonNull(entity, "entity");
        limits = Collections.unmodifiableMap(new TreeMap<>(limits));
    }
}
