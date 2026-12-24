package io.github.sudoitir.openbroker.rabbitmq.messaging;

import com.rabbitmq.client.AMQP;
import io.github.sudoitir.openbroker.BrokerException;
import io.github.sudoitir.openbroker.Deadline;
import io.github.sudoitir.openbroker.messaging.Count;
import io.github.sudoitir.openbroker.model.ResourceId;
import io.github.sudoitir.openbroker.rabbitmq.admin.QueueDepth;
import io.github.sudoitir.openbroker.rabbitmq.admin.QueueKinds;
import io.github.sudoitir.openbroker.rabbitmq.admin.RabbitMqCluster;
import io.github.sudoitir.openbroker.rabbitmq.admin.RabbitMqKinds;
import io.github.sudoitir.openbroker.rabbitmq.amqp.AmqpCalls;
import io.github.sudoitir.openbroker.rabbitmq.amqp.AmqpConnections;
import java.time.Duration;
import java.util.Map;
import java.util.Optional;
import tools.jackson.databind.JsonNode;

/**
 * What a classic or quorum queue holds. The ready messages come from a passive declare, which for a quorum queue has to be
 * {@link QueueCounts#proven}; what consumers hold comes from the last sample.
 */
final class QueueDepths {

    /** How long the leader of a quorum queue may take to answer. */
    private static final Duration ANSWER = Duration.ofSeconds(1);

    private static final String READY = "messages_ready";
    private static final String UNACKNOWLEDGED = "messages_unacknowledged";
    private static final String UNKNOWN =
            "RabbitMQ does not say how many messages the queue holds: it has no leader that"
                    + " answers, or this account may not see who leads it.";

    private static final String NO_MANAGEMENT =
            "RabbitMQ's management does not say what type the queue is, and the 0 that"
                    + " RabbitMQ gives for it proves nothing for every type.";

    private final RabbitMqCluster cluster;
    private final AmqpConnections connections;
    private final String operation;

    QueueDepths(RabbitMqCluster cluster, AmqpConnections connections, String operation) {
        this.cluster = cluster;
        this.connections = connections;
        this.operation = operation;
    }

    QueueDepth read(ResourceId queue, Deadline deadline) {
        return RabbitMqKinds.QUORUM_QUEUE.equals(queue.kind()) ? quorum(queue, deadline) : classic(queue, deadline);
    }

    private QueueDepth classic(ResourceId queue, Deadline deadline) {
        String vhost = queue.path().segments().getFirst();
        AMQP.Queue.DeclareOk now = new AmqpCalls(connections, cluster.options().clock())
                .queueDeclarePassive(vhost, queue.name(), deadline);
        Optional<JsonNode> sample =
                sample(() -> RabbitMqMessages.queueInfo(cluster, vhost, queue.name(), deadline, operation));
        if (sample.isEmpty()) {
            // It may be a quorum queue or a stream, whose 0 proves nothing.
            Count ready = sampled(now.getMessageCount(), NO_MANAGEMENT);
            return new QueueDepth(ready, ready, now.getConsumerCount() > 0, true);
        }
        QueueKinds.require(queue, sample.get());
        return depth(now, sample);
    }

    private QueueDepth quorum(ResourceId queue, Deadline deadline) {
        Optional<AMQP.Queue.DeclareOk> now =
                QueueCounts.read(cluster, connections, queue, true, ANSWER, deadline, operation);
        Optional<JsonNode> sample = sample(() -> cluster.management()
                .get(
                        RabbitMqMessages.queuePath(queue.path().segments().getFirst(), queue.name()),
                        Map.of("disable_stats", "true", "enable_queue_totals", "true"),
                        deadline,
                        operation)
                .body());
        sample.ifPresent(json -> QueueKinds.require(queue, json));
        if (now.isEmpty()) {
            long ready = number(sample, READY);
            return new QueueDepth(
                    sampled(ready, UNKNOWN), sampled(ready + number(sample, UNACKNOWLEDGED), UNKNOWN), false, true);
        }
        return depth(now.get(), sample);
    }

    /** The number of a sample that may be out of date. None is not a number that it can give. */
    private static Count sampled(long count, String why) {
        return count > 0 ? Count.estimate(count) : Count.unavailable(why);
    }

    /** All that is there is exact only when nobody can hold a message that the sample does not show yet. */
    private static QueueDepth depth(AMQP.Queue.DeclareOk now, Optional<JsonNode> sample) {
        long ready = now.getMessageCount();
        long held = number(sample, UNACKNOWLEDGED);
        boolean consumers = now.getConsumerCount() > 0;
        // Messages that were ready at the last sample and are not now may be held by somebody.
        boolean taken = ready == 0 && number(sample, READY) > 0;
        return new QueueDepth(
                Count.exact(ready),
                sample.isPresent() && held == 0 && !consumers && !taken
                        ? Count.exact(ready)
                        : Count.estimate(ready + held),
                consumers,
                true);
    }

    private static long number(Optional<JsonNode> sample, String name) {
        return sample.map(json -> json.path(name).asLong(0)).orElse(0L);
    }

    private interface Sample {
        JsonNode read();
    }

    /** Empty when management cannot say. */
    private static Optional<JsonNode> sample(Sample sample) {
        try {
            return Optional.of(sample.read());
        } catch (BrokerException _) {
            return Optional.empty();
        }
    }
}
