package io.github.sudoitir.openbroker.rabbitmq.messaging;

import com.rabbitmq.client.AMQP;
import io.github.sudoitir.openbroker.Deadline;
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

    private QueueCounts() {}

    @FunctionalInterface
    interface Question<T, E extends Exception> {
        T ask() throws E;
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
            start = System.nanoTime();
            other.ask();
            if (took - (System.nanoTime() - start) < SLOW.toNanos()) {
                return Optional.of(answer);
            }
        } while (!until.expired(clock));
        return Optional.empty();
    }
}
