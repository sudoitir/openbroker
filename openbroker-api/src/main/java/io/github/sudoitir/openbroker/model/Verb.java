package io.github.sudoitir.openbroker.model;

import io.github.sudoitir.openbroker.Incubating;

/**
 * What may be done to a kind, declared statically by the driver, like Kubernetes API verbs. A verb
 * missing from a kind means the system cannot do it; {@code Access} says whether this account may.
 */
public enum Verb {
    LIST,
    GET,
    CREATE,
    UPDATE,
    DELETE,
    PAUSE,
    RESUME,
    PURGE,
    SEEK,
    TRUNCATE,
    CLOSE,
    REASSIGN,
    ELECT_LEADER,
    RESOLVE,
    BROWSE,
    /** Showing the first messages by taking them and giving them back, which marks them. */
    @Incubating
    PEEK,
    COUNT,
    SEND,
    RECEIVE,
    /** Moving the messages one selects, by reference or by filter. */
    MOVE_MESSAGES,
    /**
     * Moving the first messages of a subscription, up to a maximum, without choosing among them: what a system that
     * gives its messages only to a consumer can do.
     */
    @Incubating
    MOVE_FIRST_MESSAGES,
    COPY_MESSAGES,
    DELETE_MESSAGES,
    RETRY_MESSAGES,
    DEAD_LETTER_MESSAGES
}
