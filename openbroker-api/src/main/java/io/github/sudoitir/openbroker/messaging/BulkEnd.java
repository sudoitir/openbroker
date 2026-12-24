package io.github.sudoitir.openbroker.messaging;

import io.github.sudoitir.openbroker.Incubating;

/** Why a bulk action ended. */
@Incubating
public enum BulkEnd {
    /** It handled every message that was selected, or as many as the selection's maximum. */
    COMPLETE,
    /** The source had no more messages to give before the maximum was reached. */
    SOURCE_EMPTY,
    /** Some of the selected messages were not handled; the outcome names them and the reason. */
    PARTIAL,
    /** The target refused a message, such as one that is full. */
    TARGET_REFUSED,
    /** The target was deleted, or cannot be reached. */
    TARGET_GONE,
    /** The source was deleted, or cannot be reached. */
    SOURCE_GONE,
    /** The next message is one this account may not pass on unchanged. */
    MESSAGE_REFUSED,
    /** The time of the call was used up. */
    DEADLINE,
    /** The caller cancelled it. */
    CANCELLED,
    /** The connection was lost. */
    LINK_LOST
}
