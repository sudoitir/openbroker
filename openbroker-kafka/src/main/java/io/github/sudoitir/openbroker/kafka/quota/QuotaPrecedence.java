package io.github.sudoitir.openbroker.kafka.quota;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/**
 * Which quota row holds an entity to a limit. For each limit key the first row that sets it wins, most specific
 * first (Kafka's documented order): user and client id; user and the default client id; user; default user and
 * client id; default user and default client id; default user; client id; default client id. An IP quota is held by its own row, then the default IP row. Pure: no cluster.
 */
final class QuotaPrecedence {

    /** The limit that holds, and the row it comes from. */
    record Resolved(double value, QuotaEntity source) {}

    private QuotaPrecedence() {}

    /**
     * Whether {@code change} holds {@code entity} to a tighter limit for any of its keys: the limit that holds it after is
     * lower than the one before, or there was none (unlimited) and there is one now, or one that held it is gone. Judged
     * by the entity's effective limit, so a user with no row of its own that is capped below its default is a lowering.
     */
    static boolean lowers(
            Map<QuotaEntity, Map<String, Double>> rows, QuotaEntity entity, Map<String, Optional<Double>> change) {
        Map<QuotaEntity, Map<String, Double>> after = apply(rows, entity, change);
        for (String key : change.keySet()) {
            Optional<Double> before = effective(rows, entity, key).map(Resolved::value);
            Optional<Double> next = effective(after, entity, key).map(Resolved::value);
            if (next.isEmpty() ? before.isPresent() : before.isEmpty() || next.get() < before.get()) {
                return true;
            }
        }
        return false;
    }

    /** The rows that can hold {@code subject} to a limit, most specific first. */
    static List<QuotaEntity> candidates(QuotaEntity subject) {
        Optional<QuotaEntity.Part> ip = subject.part(QuotaEntityType.IP);
        if (ip.isPresent()) {
            Set<QuotaEntity> out = new LinkedHashSet<>();
            out.add(subject);
            out.add(QuotaEntity.of(QuotaEntity.Part.defaultOf(QuotaEntityType.IP)));
            return List.copyOf(out);
        }
        Optional<QuotaEntity.Part> user = subject.part(QuotaEntityType.USER);
        Optional<QuotaEntity.Part> client = subject.part(QuotaEntityType.CLIENT_ID);
        List<Optional<QuotaEntity.Part>> userLevels = new ArrayList<>();
        user.ifPresent(part -> {
            if (!part.isDefault()) {
                userLevels.add(user);
            }
            userLevels.add(Optional.of(QuotaEntity.Part.defaultOf(QuotaEntityType.USER)));
        });
        userLevels.add(Optional.empty());
        Set<QuotaEntity> out = new LinkedHashSet<>();
        for (Optional<QuotaEntity.Part> level : userLevels) {
            if (client.isPresent()) {
                out.add(entity(level, client));
                if (!client.get().isDefault()) {
                    out.add(entity(level, Optional.of(QuotaEntity.Part.defaultOf(QuotaEntityType.CLIENT_ID))));
                }
            }
            if (level.isPresent()) {
                out.add(entity(level, Optional.empty()));
            }
        }
        return List.copyOf(out);
    }

    private static QuotaEntity entity(Optional<QuotaEntity.Part> user, Optional<QuotaEntity.Part> client) {
        List<QuotaEntity.Part> parts = new ArrayList<>();
        user.ifPresent(parts::add);
        client.ifPresent(parts::add);
        return new QuotaEntity(parts);
    }

    /** The limit for {@code key} that holds {@code subject}, or empty when nothing limits it. */
    static Optional<Resolved> effective(Map<QuotaEntity, Map<String, Double>> rows, QuotaEntity subject, String key) {
        for (QuotaEntity candidate : candidates(subject)) {
            Double value = rows.getOrDefault(candidate, Map.of()).get(key);
            if (value != null) {
                return Optional.of(new Resolved(value, candidate));
            }
        }
        return Optional.empty();
    }

    /**
     * The entities with a row of their own (and the changed one) whose limit for a changed key differs once {@code
     * change} is applied to {@code changed}. An entity that no row lists, such as a user covered only by a default,
     * cannot be named, so it is not here.
     */
    static List<EffectiveQuotaChange> affected(
            Map<QuotaEntity, Map<String, Double>> rows, QuotaEntity changed, Map<String, Optional<Double>> change) {
        Map<QuotaEntity, Map<String, Double>> after = apply(rows, changed, change);
        Set<QuotaEntity> subjects = new LinkedHashSet<>(rows.keySet());
        subjects.add(changed);
        List<QuotaEntity> ordered = subjects.stream()
                .sorted(Comparator.comparing(QuotaEntity::label))
                .toList();
        List<EffectiveQuotaChange> out = new ArrayList<>();
        for (QuotaEntity subject : ordered) {
            if (!candidates(subject).contains(changed)) {
                continue;
            }
            for (String key : change.keySet().stream().sorted().toList()) {
                Optional<Resolved> was = effective(rows, subject, key);
                Optional<Resolved> now = effective(after, subject, key);
                Optional<Double> before = was.map(Resolved::value);
                Optional<Double> next = now.map(Resolved::value);
                if (!before.equals(next)) {
                    out.add(new EffectiveQuotaChange(subject, key, before, next, now.map(Resolved::source)));
                }
            }
        }
        return out;
    }

    /** The rows once {@code change} is applied to {@code entity}. */
    static Map<QuotaEntity, Map<String, Double>> apply(
            Map<QuotaEntity, Map<String, Double>> rows, QuotaEntity entity, Map<String, Optional<Double>> change) {
        Map<QuotaEntity, Map<String, Double>> out = new HashMap<>();
        rows.forEach((key, value) -> out.put(key, new HashMap<>(value)));
        Map<String, Double> limits = out.computeIfAbsent(entity, ignored -> new HashMap<>());
        change.forEach((key, value) -> {
            if (value.isPresent()) {
                limits.put(key, value.get());
            } else {
                limits.remove(key);
            }
        });
        if (limits.isEmpty()) {
            out.remove(entity);
        }
        return out;
    }
}
