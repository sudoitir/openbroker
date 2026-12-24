package io.github.sudoitir.openbroker.messaging;

import io.github.sudoitir.openbroker.Incubating;

/**
 * What a peek does to the messages it shows, on a system that has to take a message to show it. All but
 * {@link #REDELIVERED} have to be accepted in the {@link PeekRequest}.
 */
@Incubating
public enum PeekEffect {
    /** The messages are marked as delivered before, which their next consumer sees. */
    REDELIVERED,
    /**
     * The peek counts as a delivery. A message that was delivered as often as its subscription allows is dropped or
     * dead-lettered, so peeking again and again loses messages.
     */
    DELIVERY_COUNTED,
    /** The messages come back only after the subscription's retry delay; consumers do not get them until then. */
    DELAYED
}
