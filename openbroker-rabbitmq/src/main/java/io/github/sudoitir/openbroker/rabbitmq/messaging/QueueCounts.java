package io.github.sudoitir.openbroker.rabbitmq.messaging;

import com.rabbitmq.client.AMQP;
import io.github.sudoitir.openbroker.BrokerException;
import io.github.sudoitir.openbroker.Deadline;
import io.github.sudoitir.openbroker.model.ResourceId;
import io.github.sudoitir.openbroker.rabbitmq.admin.RabbitMqCluster;
import io.github.sudoitir.openbroker.rabbitmq.amqp.AmqpCalls;
import io.github.sudoitir.openbroker.rabbitmq.amqp.AmqpConnections;
import java.time.Clock;
import java.time.Duration;
import java.util.Optional;

/**
 * How many messages are ready in a queue, from a passive declare. RabbitMQ waits 250 ms for the leader of a quorum queue
 * and then answers "no messages, no consumers", which would make a full queue look empty. Such an answer is asked for
 * again.
 */
final class QueueCounts {

    /** An answer that took this much longer than the broker needs for another one may be the broker giving up. */
    private static final Duration SLOW = Duration.ofMillis(200);

    private QueueCounts() {}

    @FunctionalInterface
    interface Question<T, E extends Exception> {
        T ask() throws E;
    }

    /** The answer for {@code queue}, on channels of their own. */
    static Optional<AMQP.Queue.DeclareOk> read(
            RabbitMqCluster cluster,
            AmqpConnections connections,
            ResourceId queue,
            boolean quorum,
            Deadline until,
            Deadline deadline) {
        Clock clock = cluster.options().clock();
        AmqpCalls calls = new AmqpCalls(connections, clock);
        String vhost = queue.path().segments().getFirst();
        return QueueCounts.<BrokerException>read(
                quorum,
                () -> calls.queueDeclarePassive(vhost, queue.name(), deadline),
                () -> {
                    calls.exchangeDeclarePassive(vhost, "amq.direct", deadline);
                    return true;
                },
                until,
                clock);
    }

    /**
     * The answer to {@code declare}, or empty when none could be believed until {@code until}.
     *
     * @param other a question that the queue has no part in, to tell a slow queue from a slow connection
     */
    static <E extends Exception> Optional<AMQP.Queue.DeclareOk> read(
            boolean quorum,
            Question<AMQP.Queue.DeclareOk, E> declare,
            Question<?, E> other,
            Deadline until,
            Clock clock)
            throws E {
        do {
            long start = System.nanoTime();
            AMQP.Queue.DeclareOk answer = declare.ask();
            long took = System.nanoTime() - start;
            if (!quorum || answer.getMessageCount() > 0 || answer.getConsumerCount() > 0 || took < SLOW.toNanos()) {
                return Optional.of(answer);
            }
            start = System.nanoTime();
            other.ask();
            if (took - (System.nanoTime() - start) < SLOW.toNanos()) {
                return Optional.of(answer);
            }
        } while (!until.expired(clock));
        return Optional.empty();
    }
}
