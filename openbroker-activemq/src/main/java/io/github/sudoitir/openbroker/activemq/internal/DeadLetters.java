package io.github.sudoitir.openbroker.activemq.internal;

/**
 * The one rule for which queues are dead-letter queues. The queue MBean's {@code DLQ} attribute turns true only once
 * the broker has dead-lettered something into the queue, so a queue created before that (or one that was never filled)
 * is recognised by its name too: the shared strategy's default, {@code ActiveMQ.DLQ}, and the individual strategy's,
 * {@code ActiveMQ.DLQ.<type>.<name>}. The broker's destination policy is not readable through management, so a custom
 * prefix is recognised by the attribute alone.
 */
public final class DeadLetters {

    /** The shared dead-letter queue, and the prefix of the individual ones. */
    static final String NAME = "ActiveMQ.DLQ";

    private DeadLetters() {}

    /**
     * Whether a queue is a dead-letter queue.
     *
     * @param name the queue's name
     * @param dlqAttribute the queue MBean's {@code DLQ} attribute
     */
    public static boolean is(String name, boolean dlqAttribute) {
        return dlqAttribute || name.equals(NAME) || name.startsWith(NAME + ".");
    }
}
