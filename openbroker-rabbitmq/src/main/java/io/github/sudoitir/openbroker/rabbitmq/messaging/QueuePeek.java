package io.github.sudoitir.openbroker.rabbitmq.messaging;

import com.rabbitmq.client.Channel;
import com.rabbitmq.client.GetResponse;
import com.rabbitmq.client.ShutdownSignalException;
import io.github.sudoitir.openbroker.BrokerException;
import io.github.sudoitir.openbroker.Deadline;
import io.github.sudoitir.openbroker.Dispatch;
import io.github.sudoitir.openbroker.ErrorReasons;
import io.github.sudoitir.openbroker.messaging.Count;
import io.github.sudoitir.openbroker.messaging.Message;
import io.github.sudoitir.openbroker.messaging.PeekEffect;
import io.github.sudoitir.openbroker.messaging.PeekRequest;
import io.github.sudoitir.openbroker.messaging.PeekResult;
import io.github.sudoitir.openbroker.model.ResourceId;
import io.github.sudoitir.openbroker.rabbitmq.admin.RabbitMqCluster;
import io.github.sudoitir.openbroker.rabbitmq.admin.RabbitMqErrors;
import io.github.sudoitir.openbroker.rabbitmq.amqp.AmqpConnections;
import io.github.sudoitir.openbroker.rabbitmq.amqp.MessageCodec;
import io.github.sudoitir.openbroker.support.Deadlines;
import java.io.IOException;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.jspecify.annotations.Nullable;

/**
 * One peek at a classic or quorum queue: a {@code basic.get} for each message, and all of them given back together, so
 * that no message is shown twice.
 *
 * <p>What giving back does depends on the release. A classic queue counts nothing. A quorum queue counts every return
 * until 4.2, whether by nack or by a closing channel, and drops a message at its delivery limit. On 4.4 a nack does not
 * count towards the limit, and the next consumer is told of one more delivery all the same. A release that was not tested is taken to count.
 */
final class QueuePeek {

    private static final String OPERATION = "messages.peek";
    /** What every peek does to the queue in question, so that it needs no consent. */
    private static final Set<PeekEffect> UNASKED = Set.of(PeekEffect.REDELIVERED, PeekEffect.DELIVERY_COUNTED);
    /** Enough to show; a queue of large messages is not read into memory. */
    private static final long MAX_BYTES = 16L * 1024 * 1024;

    private final RabbitMqCluster cluster;
    private final AmqpConnections connections;
    private final ResourceId queue;
    private final PeekRequest request;
    private final Deadline deadline;

    /** Set by the caller's thread when it no longer waits: take nothing more. */
    private volatile boolean abandoned;

    QueuePeek(
            RabbitMqCluster cluster,
            AmqpConnections connections,
            ResourceId queue,
            PeekRequest request,
            Deadline deadline) {
        this.cluster = cluster;
        this.connections = connections;
        this.queue = queue;
        this.request = request;
        this.deadline = deadline;
    }

    /** Refuses what the request does not accept, then shows the messages. */
    PeekResult run() {
        QueueSettings settings = QueueSettings.read(cluster, queue, deadline, OPERATION);
        // A stream answers a get by closing the connection, which others use too.
        RelayChecks.otherType("queue", queue, settings).ifPresent(why -> {
            throw RabbitMqErrors.precondition(ErrorReasons.PRECONDITION_FAILED, why);
        });
        boolean quorum = settings.quorum();
        boolean nackIsFree = !quorum || cluster.nackIsNotADelivery();
        Set<PeekEffect> effects = effects(settings, nackIsFree);
        boolean limited = quorum && settings.deliveryLimit(cluster).isPresent();
        CompletableFuture<PeekResult> result = new CompletableFuture<>();
        // On a thread of its own, so that a broker that does not answer cannot hold the caller past the deadline.
        Thread.ofPlatform().daemon().name("openbroker-rabbitmq-peek").start(() -> {
            try {
                result.complete(show(effects, limited, nackIsFree));
            } catch (RuntimeException | Error e) {
                result.completeExceptionally(e);
            }
        });
        try {
            return result.get(deadline.remaining(cluster.options().clock()).toMillis(), TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            abandoned = true;
            throw Deadlines.cancelled(RabbitMqCluster.CLUSTER, e);
        } catch (TimeoutException _) {
            abandoned = true;
            throw Deadlines.exceeded(RabbitMqCluster.CLUSTER, Dispatch.IN_DOUBT);
        } catch (ExecutionException e) {
            throw LinkEnv.failure(e.getCause(), Optional.of(queue));
        }
    }

    private Set<PeekEffect> effects(QueueSettings settings, boolean nackIsFree) {
        Set<PeekEffect> effects = EnumSet.of(PeekEffect.REDELIVERED);
        if (settings.quorum()) {
            // Every release tells the next consumer of one more delivery, in one header or another.
            effects.add(PeekEffect.DELIVERY_COUNTED);
            settings.unknown().ifPresent(why -> {
                throw RabbitMqErrors.precondition(
                        ErrorReasons.PRECONDITION_FAILED,
                        "The delivery limit of the queue is not known, so it may drop the messages a peek gives back. "
                                + why);
            });
            OptionalLong limit = settings.deliveryLimit(cluster);
            if (limit.isPresent() && !nackIsFree && limit.getAsLong() == 0) {
                throw RabbitMqErrors.precondition(
                        ErrorReasons.PRECONDITION_FAILED,
                        "The queue has a delivery limit that allows no second delivery, so it would drop or dead-letter"
                                + " every message a peek gives back. Raise the limit first.");
            }
            // With a limit of 0 on a release where a nack is free, a lost connection still drops what is shown.
            if (limit.isPresent() && (!nackIsFree || limit.getAsLong() == 0)) {
                effects.add(PeekEffect.DELIVERY_LIMIT_USED);
            }
            if (delaysReturns(settings)) {
                effects.add(PeekEffect.DELAYED);
            }
        }
        Set<PeekEffect> refused = EnumSet.copyOf(effects);
        refused.removeAll(UNASKED);
        refused.removeAll(request.accepted());
        if (!refused.isEmpty()) {
            throw RabbitMqErrors.notAccepted(refused, refusal(refused));
        }
        return effects;
    }

    private static String refusal(Set<PeekEffect> refused) {
        List<String> why = new ArrayList<>();
        if (refused.contains(PeekEffect.DELIVERY_LIMIT_USED)) {
            why.add(
                    "A peek uses up one delivery of the messages it shows, and the queue drops or dead-letters a message"
                            + " that is over its delivery limit.");
        }
        if (refused.contains(PeekEffect.DELAYED)) {
            why.add("The queue holds back the messages a peek gives back for its retry delay.");
        }
        return String.join(" ", why) + " Accept this in the request to peek all the same.";
    }

    /** Whether the queue has a delayed retry (from 4.4), which holds back returned messages. */
    private static boolean delaysReturns(QueueSettings settings) {
        return settings.values("delayed-retry-type").stream()
                .anyMatch(type -> type.isString() && !"disabled".equals(type.asString()));
    }

    private PeekResult show(Set<PeekEffect> effects, boolean limited, boolean nackIsFree) {
        Channel channel = null;
        List<Message> shown = new ArrayList<>();
        long behind = 0;
        try {
            channel = connections
                    .connection(queue.path().segments().getFirst(), deadline)
                    .createChannel();
            if (channel == null) {
                throw new IOException("RabbitMQ gave no channel: the connection's limit is reached.");
            }
            long bytes = 0;
            long last = 0;
            while (!abandoned && shown.size() < request.limit() && bytes < MAX_BYTES) {
                GetResponse next = channel.basicGet(queue.name(), false);
                if (next == null) {
                    behind = 0;
                    break;
                }
                last = next.getEnvelope().getDeliveryTag();
                bytes += next.getBody().length;
                behind = next.getMessageCount();
                shown.add(MessageCodec.message(
                        queue, next.getEnvelope(), next.getProps(), next.getBody(), request.maxBodyBytes()));
            }
            // Where a nack counts as much as a closing channel, the channel gives them back, which keeps their order.
            if (last > 0 && nackIsFree) {
                channel.basicNack(last, true, true);
                // Answered after the nack, so the messages are back when the caller looks.
                channel.queueDeclarePassive(queue.name());
            }
        } catch (IOException | ShutdownSignalException e) {
            BrokerException failure = LinkEnv.failure(e, Optional.of(queue));
            if (shown.isEmpty()) {
                throw failure;
            }
            // The messages were seen, and the broker gives them back itself, which a quorum queue counts.
            Set<PeekEffect> more = EnumSet.copyOf(effects);
            if (limited) {
                more.add(PeekEffect.DELIVERY_LIMIT_USED);
            }
            return new PeekResult(shown, Count.unavailable("The connection was lost."), more);
        } finally {
            close(channel);
        }
        return new PeekResult(shown, Count.estimate(behind), shown.isEmpty() ? Set.of() : effects);
    }

    private static void close(@Nullable Channel channel) {
        try {
            if (channel != null && channel.isOpen()) {
                channel.close();
            }
        } catch (IOException | TimeoutException | ShutdownSignalException _) {
            // The channel is gone either way.
        }
    }
}
