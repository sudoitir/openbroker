package io.github.sudoitir.openbroker.kafka.admin;

import io.github.sudoitir.openbroker.BrokerException;
import io.github.sudoitir.openbroker.Deadline;
import io.github.sudoitir.openbroker.Dispatch;
import io.github.sudoitir.openbroker.NodeId;
import io.github.sudoitir.openbroker.Status;
import io.github.sudoitir.openbroker.support.Deadlines;
import java.time.Clock;
import java.time.Duration;
import java.util.Collection;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.UnaryOperator;
import org.apache.kafka.common.KafkaFuture;
import org.jspecify.annotations.Nullable;

/** Waits for Admin futures within one call's deadline and reports their failures as the SDK's. */
public final class Await {

    /** How often something that was listed is asked for before it counts as gone. */
    private static final int ATTEMPTS = 5;

    private static final Duration PAUSE = Duration.ofMillis(50);

    private final Deadline deadline;
    private final Clock clock;
    private final NodeId node;

    Await(Deadline deadline, Clock clock, NodeId node) {
        this.deadline = deadline;
        this.clock = clock;
        this.node = node;
    }

    /** The time left, for the {@code timeoutMs} of an Admin call's options. */
    public int timeoutMs() {
        return (int) Math.clamp(deadline.remaining(clock).toMillis(), 1, Integer.MAX_VALUE);
    }

    boolean expired() {
        return deadline.expired(clock);
    }

    /**
     * The same wait with an earlier end, which leaves {@code reserve} of the time to what follows, or a quarter of it
     * when that is less.
     */
    Await reserving(Duration reserve) {
        Duration left = deadline.remaining(clock);
        Duration quarter = left.dividedBy(4);
        return new Await(
                Deadline.after(left.minus(quarter.compareTo(reserve) < 0 ? quarter : reserve), clock), clock, node);
    }

    /** The failure of a call whose time ran out. */
    BrokerException exceeded() {
        return Deadlines.exceeded(node, Dispatch.IN_DOUBT);
    }

    public <T> T get(KafkaFuture<T> future) {
        return get(future, null);
    }

    /** Waits for the future; empty when the cluster no longer has what was asked for, as in a listing that takes a while. */
    <T> Optional<T> found(KafkaFuture<T> future) {
        try {
            return Optional.of(get(future));
        } catch (BrokerException e) {
            if (e.status() != Status.NOT_FOUND) {
                throw e;
            }
            return Optional.empty();
        }
    }

    /**
     * Asks for the names, and up to four times more for those that are not found: the broker that is asked may not have heard
     * of a new topic yet. Gives those that count as gone after that.
     *
     * @param ask asks for the names it gets and gives those of them that were not found
     */
    <K> Set<K> askAgain(Collection<K> names, UnaryOperator<Set<K>> ask) {
        Set<K> missing = Set.copyOf(names);
        for (int attempt = 0; attempt < ATTEMPTS && !missing.isEmpty(); attempt++) {
            if (attempt > 0) {
                try {
                    Thread.sleep(PAUSE);
                } catch (InterruptedException e) {
                    throw Deadlines.cancelled(node, e);
                }
            }
            missing = ask.apply(missing);
        }
        return missing;
    }

    /** Waits for the future; an authorization refusal names {@code call} and the ACL Kafka checks for it. */
    public <T> T get(KafkaFuture<T> future, KafkaErrors.@Nullable Call call) {
        try {
            return future.get(Math.max(1, deadline.remaining(clock).toMillis()), TimeUnit.MILLISECONDS);
        } catch (ExecutionException e) {
            throw KafkaErrors.of(e.getCause() == null ? e : e.getCause(), node, call);
        } catch (TimeoutException e) {
            throw exceeded();
        } catch (InterruptedException e) {
            throw Deadlines.cancelled(node, e);
        }
    }
}
