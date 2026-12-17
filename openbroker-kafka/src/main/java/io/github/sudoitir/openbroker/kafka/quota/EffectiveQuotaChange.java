package io.github.sudoitir.openbroker.kafka.quota;

import java.util.Objects;
import java.util.Optional;

/**
 * What a change does to one entity that already has a quota of its own: the limit it is held to for {@code key}
 * before and after. Empty means no limit.
 *
 * @param source the entity whose own limit supplies {@code after}; empty when nothing limits the key afterwards
 */
public record EffectiveQuotaChange(
        QuotaEntity entity, String key, Optional<Double> before, Optional<Double> after, Optional<QuotaEntity> source) {

    public EffectiveQuotaChange {
        Objects.requireNonNull(entity, "entity");
        Objects.requireNonNull(key, "key");
        Objects.requireNonNull(before, "before");
        Objects.requireNonNull(after, "after");
        Objects.requireNonNull(source, "source");
    }
}
