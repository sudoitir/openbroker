package io.github.sudoitir.openbroker.rabbitmq.messaging;

import com.rabbitmq.client.AMQP;
import io.github.sudoitir.openbroker.BrokerException;
import io.github.sudoitir.openbroker.Deadline;
import io.github.sudoitir.openbroker.messaging.Count;
import io.github.sudoitir.openbroker.model.ResourceId;
import io.github.sudoitir.openbroker.rabbitmq.admin.QueueDepth;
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
        // Whatever the caller named it: what a quorum queue says has to be proven.
        boolean quorum =
                sample.map(json -> json.path("type").asString("")).orElse("").equals("quorum");
        return quorum ? quorum(queue, deadline) : depth(now, sample);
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
        long sampledReady = sample.map(json -> json.path(READY).asLong(0)).orElse(0L);
        if (now.isEmpty()) {
            long held = sample.map(json -> json.path(UNACKNOWLEDGED).asLong(0)).orElse(0L);
            return new QueueDepth(sampled(sampledReady), sampled(sampledReady + held), false);
        }
        QueueDepth depth = depth(now.get(), sample);
        // Messages that were ready at the last sample and are not now may be held by somebody.
        return now.get().getMessageCount() == 0 && sampledReady > 0 && depth.all() instanceof Count.Exact(long all)
                ? new QueueDepth(depth.ready(), Count.estimate(all), depth.consumers())
                : depth;
    }

    /** The number of a sample that may be out of date. None is not a number that it can give. */
    private static Count sampled(long count) {
        return count > 0 ? Count.estimate(count) : Count.unavailable(UNKNOWN);
    }

    private static QueueDepth depth(AMQP.Queue.DeclareOk now, Optional<JsonNode> sample) {
        long ready = now.getMessageCount();
        long held = sample.map(json -> json.path(UNACKNOWLEDGED).asLong(0)).orElse(0L);
        return new QueueDepth(
                Count.exact(ready),
                sample.isPresent() && held == 0 ? Count.exact(ready) : Count.estimate(ready + held),
                now.getConsumerCount() > 0);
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
