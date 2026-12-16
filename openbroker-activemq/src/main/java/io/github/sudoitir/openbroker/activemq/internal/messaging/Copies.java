package io.github.sudoitir.openbroker.activemq.internal.messaging;

import io.github.sudoitir.openbroker.messaging.Message;
import io.github.sudoitir.openbroker.messaging.OutboundMessage;
import io.github.sudoitir.openbroker.messaging.PropertyValue;
import java.util.Map;

/** The copies a receiver sends in place of a message it settles, and the attempt a held message is on. */
final class Copies {

    /** Why a message was dead-lettered. */
    static final String DEAD_LETTER_REASON = "openbroker.dead_letter_reason";

    private Copies() {}

    /**
     * The message as it is handed out again after a delayed release: on the next attempt when the release counted
     * as a failed delivery, and on the same one when it did not.
     */
    static Message reattempt(Message message, boolean counted) {
        int attempt = message.headers().deliveryCount().orElse(1);
        return new Message(
                message.ref(),
                message.headers().toBuilder()
                        .deliveryCount(counted ? attempt + 1 : attempt)
                        .build(),
                message.properties(),
                message.body(),
                message.truncated(),
                message.extensions());
    }

    /** A copy for a dead-letter destination, carrying why. */
    static OutboundMessage deadLetter(Message message, String reason) {
        return OutboundMessage.copyOf(message)
                .withHeaders(message.headers().toBuilder()
                        .id(null)
                        .deduplicationId(null)
                        .deliveryCount(null)
                        .deliverAt(null)
                        .origin(null)
                        .originId(null)
                        .build())
                .withProperties(Map.of(DEAD_LETTER_REASON, PropertyValue.of(reason)));
    }
}
