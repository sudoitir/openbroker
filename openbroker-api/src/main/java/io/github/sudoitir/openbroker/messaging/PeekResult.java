package io.github.sudoitir.openbroker.messaging;

import io.github.sudoitir.openbroker.Incubating;
import java.util.List;
import java.util.Objects;
import java.util.Set;

/**
 * What a peek showed and what it did to it.
 *
 * @param messages the messages, in the subscription's order. Each is as it was before this peek, and its reference names
 *     no message afterwards: the system gives none that lasts
 * @param behind how many messages were ready behind the last one shown
 * @param effects what the peek did to the messages shown; empty when it showed none
 */
@Incubating
public record PeekResult(List<Message> messages, Count behind, Set<PeekEffect> effects) {

    public PeekResult {
        messages = List.copyOf(messages);
        Objects.requireNonNull(behind, "behind");
        effects = Set.copyOf(effects);
    }
}
