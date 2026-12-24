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
import java.util.concurrent.locks.LockSupport;

/**
 * How many messages are ready in a queue, from a passive declare. RabbitMQ answers "no messages, no consumers" for a
 * quorum queue that has no leader, at once, and for one whose leader takes more than 250 ms. A member that has just
 * come back can also count too few. Such an answer is asked for again.
 */
final class QueueCounts {

    /** An answer that took this much longer than the broker needs for another one may be the broker giving up. */
    private static final Duration SLOW = Duration.ofMillis(200);

    private static final Duration AGAIN = Duration.ofMillis(50);

    private static final int COMPARISONS = 3;

    private QueueCounts() {}

    @FunctionalInterface
    interface Question<T, E extends Exception> {
        T ask() throws E;
    }

    /** What {@code queue} says, on channels of its own, when that is {@link #proven} within {@code patience}. */
    static Optional<AMQP.Queue.DeclareOk> read(
            RabbitMqCluster cluster,
            AmqpConnections connections,
            ResourceId queue,
            boolean quorum,
            Duration patience,
            Deadline deadline,
            String operation) {
        Clock clock = cluster.options().clock();
        Deadline longest = Deadline.after(patience, clock);
        Deadline until = longest.at().isBefore(deadline.at()) ? longest : deadline;
        AmqpCalls calls = new AmqpCalls(connections, clock);
        String vhost = queue.path().segments().getFirst();
        return QueueCounts.<BrokerException>proven(
                quorum,
                () -> calls.queueDeclarePassive(vhost, queue.name(), deadline),
                () -> {
                    calls.exchangeDeclarePassive(vhost, "amq.direct", deadline);
                    return true;
                },
                QueueLeader.of(cluster, queue, until, operation),
                until,
                clock);
    }

    /**
     * The answer to {@code declare} while one leader led the queue from before the question until after the answer, with
     * everything counted that was in its log before. Empty when there was no such answer until {@code until}.
     *
     * @param leader who leads the queue, for a quorum queue
     * @param other as in {@link #unproven}
     */
    static <E extends Exception> Optional<AMQP.Queue.DeclareOk> proven(
            boolean quorum,
            Question<AMQP.Queue.DeclareOk, E> declare,
            Question<?, E> other,
            QueueLeader.Question leader,
            Deadline until,
            Clock clock)
            throws E {
        if (!quorum) {
            return Optional.of(declare.ask());
        }
        Optional<QueueLeader> first = Optional.empty();
        do {
            Optional<QueueLeader> before = leader.now();
            if (before.isPresent()) {
                first = first.filter(before.get()::leadsStill).or(() -> before);
                if (before.get().applied() >= first.get().logged()) {
                    Optional<AMQP.Queue.DeclareOk> answer = unproven(true, declare, other, until, clock);
                    if (answer.isPresent()
                            && leader.now().filter(before.get()::leadsStill).isPresent()) {
                        return answer;
                    }
                }
            }
            LockSupport.parkNanos(AGAIN.toNanos());
        } while (!until.expired(clock) && !Thread.currentThread().isInterrupted());
        return Optional.empty();
    }

    /**
     * The answer to {@code declare}, or empty when each until {@code until} was as slow as one the broker gave up on. A
     * queue without a leader passes this, so an answer of 0 needs another proof.
     *
     * @param other a question that the queue has no part in, to tell a slow queue from a slow connection
     */
    static <E extends Exception> Optional<AMQP.Queue.DeclareOk> unproven(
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
            if (took - fastest(other) < SLOW.toNanos()) {
                return Optional.of(answer);
            }
        } while (!until.expired(clock));
        return Optional.empty();
    }

    /** What an answer takes at least: a single one can be slow for a reason of its own. */
    private static <E extends Exception> long fastest(Question<?, E> question) throws E {
        long fastest = Long.MAX_VALUE;
        for (int i = 0; i < COMPARISONS; i++) {
            long start = System.nanoTime();
            question.ask();
            fastest = Math.min(fastest, System.nanoTime() - start);
        }
        return fastest;
    }
}
