package io.github.sudoitir.openbroker.messaging;

import io.github.sudoitir.openbroker.Incubating;
import io.github.sudoitir.openbroker.access.Remedy;
import java.util.Objects;
import java.util.Optional;

/**
 * Why the system ended a browse page before the subscription's end, for a limit of its own, such as a
 * browse window that reaches only so far from the head. More messages remain past it, and a cursor
 * cannot reach them.
 *
 * @param reason the limit, for a person: what ended the page and how far it reached
 * @param remedy the change to the system that widens or removes the limit, when there is one
 */
@Incubating
public record BrowseBound(String reason, Optional<Remedy> remedy) {

    public BrowseBound {
        Objects.requireNonNull(reason, "reason");
        Objects.requireNonNull(remedy, "remedy");
    }
}
