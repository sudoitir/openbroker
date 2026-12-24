package io.github.sudoitir.openbroker.messaging;

import io.github.sudoitir.openbroker.Incubating;

/**
 * What a peek does to the messages it shows, on a system that has to take a message to show it. {@link #REDELIVERED} and
 * {@link #DELIVERY_COUNTED} are only reported; the others have to be accepted in the {@link PeekRequest}.
 *
 * <p>Values are added when a system does something else to a message. So list the effects you accept, one by one, and
 * never pass {@code values()}, which would accept what you have not read about; and give a {@code switch} a default.
 */
@Incubating
public enum PeekEffect {
    /** The messages are marked as delivered before, which their next consumer sees. */
    REDELIVERED,
    /**
     * The delivery count of the messages goes up, as their next consumer sees it. An application that gives up on a
     * message by that count gives up earlier.
     */
    DELIVERY_COUNTED,
    /**
     * The peek uses up one of the deliveries that the subscription allows. It drops or dead-letters a message that has
     * none left, so peeking again and again loses messages.
     */
    DELIVERY_LIMIT_USED,
    /** The messages come back only after the subscription's retry delay; consumers do not get them until then. */
    DELAYED
}
