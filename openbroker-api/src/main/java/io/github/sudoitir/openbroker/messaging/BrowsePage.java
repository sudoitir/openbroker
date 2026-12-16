package io.github.sudoitir.openbroker.messaging;

import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * One page of a browse: the messages, a cursor to continue, the total, and whether the system bounded it.
 *
 * @param messages the messages of this page, in the subscription's order
 * @param next where the next page starts, or empty when there is none to read
 * @param total how many messages the browse covers
 * @param bound present when the system, not the subscription's end or the requested page size, ended the
 *     page, so messages remain that this browse cannot reach
 */
public record BrowsePage(List<Message> messages, Optional<Cursor> next, Total total, Optional<BrowseBound> bound) {

    public BrowsePage {
        messages = List.copyOf(messages);
        Objects.requireNonNull(next, "next");
        Objects.requireNonNull(total, "total");
        Objects.requireNonNull(bound, "bound");
    }

    /** A page the system did not bound. */
    public BrowsePage(List<Message> messages, Optional<Cursor> next, Total total) {
        this(messages, next, total, Optional.empty());
    }
}
