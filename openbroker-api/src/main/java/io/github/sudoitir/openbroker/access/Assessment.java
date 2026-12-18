package io.github.sudoitir.openbroker.access;

import java.util.Objects;
import java.util.Optional;

/**
 * Whether a capability is available, why, and how to make it so. Unknown is not unavailable.
 *
 * @param cause for an unavailable capability, the kind of thing that would have to change, when the driver can say
 */
public record Assessment(Status status, String reason, Optional<Remedy> remedy, Optional<Cause> cause) {

    public enum Status {
        AVAILABLE,
        UNAVAILABLE,
        UNKNOWN
    }

    /** What stands between the cluster and an unavailable capability. */
    public enum Cause {
        /** The software is too old: only an upgrade provides it. */
        VERSION,
        /** The system runs in a mode that does not have it. */
        MODE,
        /** A setting an operator can change provides it. */
        CONFIGURATION
    }

    public Assessment {
        Objects.requireNonNull(status, "status");
        Objects.requireNonNull(reason, "reason");
        Objects.requireNonNull(remedy, "remedy");
        Objects.requireNonNull(cause, "cause");
    }

    public Assessment(Status status, String reason, Optional<Remedy> remedy) {
        this(status, reason, remedy, Optional.empty());
    }

    public static Assessment available(String reason) {
        return new Assessment(Status.AVAILABLE, reason, Optional.empty());
    }

    public static Assessment unavailable(String reason, Optional<Remedy> remedy) {
        return new Assessment(Status.UNAVAILABLE, reason, remedy);
    }

    public static Assessment unavailable(String reason, Cause cause, Optional<Remedy> remedy) {
        return new Assessment(Status.UNAVAILABLE, reason, remedy, Optional.of(cause));
    }

    public static Assessment unknown(String reason) {
        return new Assessment(Status.UNKNOWN, reason, Optional.empty());
    }
}
