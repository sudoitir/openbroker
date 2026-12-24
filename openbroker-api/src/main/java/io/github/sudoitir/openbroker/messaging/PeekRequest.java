package io.github.sudoitir.openbroker.messaging;

import io.github.sudoitir.openbroker.Incubating;
import java.util.Set;

/**
 * A peek at the front of a subscription.
 *
 * @param limit the most messages to show, at most {@link #MAX_MESSAGES}: while they are shown nobody else gets them
 * @param maxBodyBytes the most body bytes to return per message; a longer body is cut and marked truncated
 * @param accepted the effects the caller accepts, named one by one: {@link PeekEffect} gets new values. The driver refuses a peek with an effect that is not here, before it
 *     takes a message
 */
@Incubating
public record PeekRequest(int limit, long maxBodyBytes, Set<PeekEffect> accepted) {

    /** The most messages one peek shows. */
    public static final int MAX_MESSAGES = 20;

    public PeekRequest {
        if (limit <= 0 || limit > MAX_MESSAGES) {
            throw new IllegalArgumentException("limit must be 1 to " + MAX_MESSAGES);
        }
        if (maxBodyBytes < 0) {
            throw new IllegalArgumentException("maxBodyBytes must not be negative");
        }
        accepted = Set.copyOf(accepted);
    }

    /** A peek that accepts nothing beyond the mark and the count of one more delivery. */
    public PeekRequest(int limit, long maxBodyBytes) {
        this(limit, maxBodyBytes, Set.of());
    }
}
