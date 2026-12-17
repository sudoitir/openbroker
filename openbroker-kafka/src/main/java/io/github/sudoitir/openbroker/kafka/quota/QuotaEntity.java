package io.github.sudoitir.openbroker.kafka.quota;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.EnumSet;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * Who a quota is set for: a user, a client id, both, or an IP address. A part with no name is the default for its
 * type. Parts are kept in a fixed order (user, then client id), so equal entities are equal however they were built.
 *
 * @param parts one or two parts, at most one of each type; an IP part stands alone
 */
public record QuotaEntity(List<Part> parts) {

    /** One component of an entity. An empty name is the default for the type. */
    public record Part(QuotaEntityType type, Optional<String> name) {

        public Part {
            Objects.requireNonNull(type, "type");
            Objects.requireNonNull(name, "name");
            if (name.isPresent() && name.get().isEmpty()) {
                throw new IllegalArgumentException("A quota entity name is not empty; leave it out for the default.");
            }
        }

        public static Part named(QuotaEntityType type, String name) {
            return new Part(type, Optional.of(name));
        }

        public static Part defaultOf(QuotaEntityType type) {
            return new Part(type, Optional.empty());
        }

        /** Whether this part is the default for its type. */
        public boolean isDefault() {
            return name.isEmpty();
        }
    }

    public QuotaEntity {
        Objects.requireNonNull(parts, "parts");
        if (parts.isEmpty() || parts.size() > 2) {
            throw new IllegalArgumentException("A quota entity has one or two parts.");
        }
        EnumSet<QuotaEntityType> seen = EnumSet.noneOf(QuotaEntityType.class);
        for (Part part : parts) {
            if (!seen.add(part.type())) {
                throw new IllegalArgumentException("A quota entity has at most one " + part.type() + " part.");
            }
        }
        if (seen.contains(QuotaEntityType.IP) && parts.size() > 1) {
            throw new IllegalArgumentException("An IP quota does not combine with another part.");
        }
        List<Part> sorted = new ArrayList<>(parts);
        sorted.sort(Comparator.comparingInt(part -> part.type().ordinal()));
        parts = List.copyOf(sorted);
    }

    public static QuotaEntity of(Part... parts) {
        return new QuotaEntity(List.of(parts));
    }

    /** The part of {@code type}, when the entity has one. */
    public Optional<Part> part(QuotaEntityType type) {
        return parts.stream().filter(part -> part.type() == type).findFirst();
    }

    /** Whether any part is a default, so the entity covers names it does not list. */
    public boolean touchesDefault() {
        return parts.stream().anyMatch(Part::isDefault);
    }

    /** A reading of the entity, such as {@code user app, client-id loader} or {@code default for users}. */
    public String label() {
        List<String> out = new ArrayList<>();
        for (Part part : parts) {
            String type = part.type().kafkaName();
            out.add(part.name().map(name -> type + " " + name).orElse("default " + type));
        }
        return String.join(", ", out);
    }
}
