package io.github.sudoitir.openbroker.kafka.quota;

import java.util.Objects;
import java.util.Optional;

/** Which quotas to list: those with an entity of a type, optionally with a given name. Empty lists them all. */
public record QuotaFilter(Optional<QuotaEntityType> type, Optional<String> name) {

    public QuotaFilter {
        Objects.requireNonNull(type, "type");
        Objects.requireNonNull(name, "name");
        if (name.isPresent() && type.isEmpty()) {
            throw new IllegalArgumentException("A name filter needs a type.");
        }
    }

    public static QuotaFilter all() {
        return new QuotaFilter(Optional.empty(), Optional.empty());
    }

    public static QuotaFilter of(QuotaEntityType type) {
        return new QuotaFilter(Optional.of(type), Optional.empty());
    }

    public static QuotaFilter of(QuotaEntityType type, String name) {
        return new QuotaFilter(Optional.of(type), Optional.of(name));
    }
}
