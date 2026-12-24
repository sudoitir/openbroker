package io.github.sudoitir.openbroker.messaging;

import io.github.sudoitir.openbroker.Incubating;
import java.time.Instant;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;

/** Which messages a bulk action applies to. */
public sealed interface Selection {

    /**
     * The most messages the action may take, or empty for no bound. It holds also while new messages arrive, so an
     * action on a subscription that is still being produced to ends. A driver that cannot keep to a maximum refuses
     * the selection; it never ignores the bound.
     */
    @Incubating
    default OptionalLong maximum() {
        return OptionalLong.empty();
    }

    /** The first {@code maximum} messages in the subscription's order, whatever they are. */
    @Incubating
    static Selection first(long maximum) {
        return new All(Optional.empty(), OptionalLong.of(maximum));
    }

    record ById(Set<MessageRef> refs) implements Selection {
        public ById {
            refs = Set.copyOf(refs);
        }
    }

    /**
     * The messages matching a filter, and, when bounded, only those produced at or before that time,
     * so a selection over a queue still being produced to has an end.
     */
    record ByFilter(
            MessageFilter filter,
            Optional<Instant> producedAtOrBefore,
            @Incubating OptionalLong maximum) implements Selection {
        public ByFilter {
            Objects.requireNonNull(filter, "filter");
            Objects.requireNonNull(producedAtOrBefore, "producedAtOrBefore");
            requirePositive(maximum);
        }

        public ByFilter(MessageFilter filter, Optional<Instant> producedAtOrBefore) {
            this(filter, producedAtOrBefore, OptionalLong.empty());
        }
    }

    /** Every message, optionally bounded by production time and by number. */
    record All(
            Optional<Instant> producedAtOrBefore,
            @Incubating OptionalLong maximum) implements Selection {
        public All {
            Objects.requireNonNull(producedAtOrBefore, "producedAtOrBefore");
            requirePositive(maximum);
        }

        public All(Optional<Instant> producedAtOrBefore) {
            this(producedAtOrBefore, OptionalLong.empty());
        }
    }

    private static void requirePositive(OptionalLong maximum) {
        Objects.requireNonNull(maximum, "maximum");
        if (maximum.isPresent() && maximum.getAsLong() <= 0) {
            throw new IllegalArgumentException("maximum must be positive");
        }
    }
}
