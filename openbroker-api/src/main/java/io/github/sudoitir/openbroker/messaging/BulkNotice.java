package io.github.sudoitir.openbroker.messaging;

import io.github.sudoitir.openbroker.Incubating;
import java.util.Objects;

/**
 * Something a person should know before a bulk action runs.
 *
 * @param code what it is about, for a program: one of the constants here, an error reason, or a driver's own
 * @param refuses whether the driver refuses the action because of it
 * @param text the same for a person
 */
@Incubating
public record BulkNotice(String code, boolean refuses, String text) {

    /** Others take messages from the source; what they hold is not moved. */
    public static final String OTHER_CONSUMERS = "OTHER_CONSUMERS";
    /** The target has less room than there are messages, or drops its oldest message when it is full. */
    public static final String TARGET_LIMIT = "TARGET_LIMIT";
    /** The target removes messages after a time. */
    public static final String TARGET_EXPIRES = "TARGET_EXPIRES";
    /** The source drops or dead-letters a message that was delivered too often, and an interruption counts. */
    public static final String DELIVERY_LIMIT = "DELIVERY_LIMIT";
    /** The time a message has left to live starts again in the target. */
    public static final String EXPIRY_RESTARTS = "EXPIRY_RESTARTS";
    /** Some headers do not go along. */
    public static final String HEADERS_REMOVED = "HEADERS_REMOVED";

    public BulkNotice {
        Objects.requireNonNull(code, "code");
        Objects.requireNonNull(text, "text");
    }
}
