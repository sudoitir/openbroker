package io.github.sudoitir.openbroker.rabbitmq.messaging;

import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ShutdownSignalException;
import io.github.sudoitir.openbroker.BrokerException;
import io.github.sudoitir.openbroker.ClusterSpec;
import io.github.sudoitir.openbroker.Deadline;
import io.github.sudoitir.openbroker.Dispatch;
import io.github.sudoitir.openbroker.Endpoint;
import io.github.sudoitir.openbroker.ErrorInfo;
import io.github.sudoitir.openbroker.ErrorReasons;
import io.github.sudoitir.openbroker.NodeSpec;
import io.github.sudoitir.openbroker.Partial;
import io.github.sudoitir.openbroker.Plane;
import io.github.sudoitir.openbroker.Status;
import io.github.sudoitir.openbroker.messaging.BrowsePage;
import io.github.sudoitir.openbroker.messaging.BrowseRequest;
import io.github.sudoitir.openbroker.messaging.BulkOutcome;
import io.github.sudoitir.openbroker.messaging.BulkPreview;
import io.github.sudoitir.openbroker.messaging.Count;
import io.github.sudoitir.openbroker.messaging.Denominator;
import io.github.sudoitir.openbroker.messaging.MessageAction;
import io.github.sudoitir.openbroker.messaging.MessageField;
import io.github.sudoitir.openbroker.messaging.MessageFilter;
import io.github.sudoitir.openbroker.messaging.Messages;
import io.github.sudoitir.openbroker.messaging.OutboundMessage;
import io.github.sudoitir.openbroker.messaging.PeekRequest;
import io.github.sudoitir.openbroker.messaging.PeekResult;
import io.github.sudoitir.openbroker.messaging.ReceiverOptions;
import io.github.sudoitir.openbroker.messaging.Selection;
import io.github.sudoitir.openbroker.messaging.SendReceipt;
import io.github.sudoitir.openbroker.messaging.SendTarget;
import io.github.sudoitir.openbroker.messaging.Total;
import io.github.sudoitir.openbroker.model.ResourceId;
import io.github.sudoitir.openbroker.model.Scope;
import io.github.sudoitir.openbroker.rabbitmq.admin.RabbitMqCluster;
import io.github.sudoitir.openbroker.rabbitmq.admin.RabbitMqErrors;
import io.github.sudoitir.openbroker.rabbitmq.admin.RabbitMqKinds;
import io.github.sudoitir.openbroker.rabbitmq.amqp.AmqpCalls;
import io.github.sudoitir.openbroker.rabbitmq.amqp.AmqpConnections;
import io.github.sudoitir.openbroker.rabbitmq.amqp.MessageCodec;
import io.github.sudoitir.openbroker.rabbitmq.amqp.PooledAmqpConnections;
import io.github.sudoitir.openbroker.support.Deadlines;
import java.io.IOException;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import tools.jackson.databind.JsonNode;

/**
 * {@link Messages}: browse (streams only), peek (queues only), count, send and the move of a queue's first messages. A count by a field and
 * every other bulk action is {@code UNIMPLEMENTED}.
 *
 * <p>A browse reads a stream through {@link StreamReader}; a queue is refused before any channel or request, because
 * RabbitMQ gives a queue's messages only to a consumer, which takes them. A send publishes one message on a channel in
 * confirm mode opened for it and waits for the confirm within the call's deadline.
 */
public final class RabbitMqMessages implements Messages, AutoCloseable {

    private static final String MESSAGES_COUNT = "messages.count";
    private static final String DEFAULT_EXCHANGE_ID = "amq.default";

    private static final String NO_FIELD_COUNT =
            "RabbitMQ cannot count by a field without taking the messages off the queue.";

    private static final String NO_FILTER_COUNT = "RabbitMQ cannot count by a filter without taking messages.";

    private static final String NO_BULK =
            "RabbitMQ cannot choose among the messages of a queue, nor copy or delete some of them: a queue gives its"
                    + " messages only to a consumer, in order. Move the first messages of a queue, up to a maximum.";

    private static final Duration SAMPLE_WAIT = Duration.ofMillis(500);
    private static final Duration LONGEST_SAMPLE = Duration.ofSeconds(15);
    /** The time of a call that leaves the move some seconds after the longest wait for a sample. */
    private static final Duration ENOUGH_TO_SAMPLE = Duration.ofSeconds(20);

    private final RabbitMqCluster cluster;
    private final AmqpConnections connections;
    private final ConcurrentMap<ResourceId, StreamReader.Known> firstOffsets = new ConcurrentHashMap<>();

    public RabbitMqMessages(RabbitMqCluster cluster) {
        this(cluster, new PooledAmqpConnections(cluster));
    }

    /** The facet over {@code connections}, which its caller closes (the connection shares one pool). */
    public RabbitMqMessages(RabbitMqCluster cluster, AmqpConnections connections) {
        this.cluster = cluster;
        this.connections = connections;
    }

    @Override
    public BrowsePage browse(ResourceId subscription, Scope scope, BrowseRequest request) {
        StreamReader.requireStream(subscription);
        return reader(subscription).browse(request);
    }

    /** Shows the first messages of a classic or quorum queue; a stream is browsed instead. */
    @Override
    public PeekResult peek(ResourceId subscription, Scope scope, PeekRequest request) {
        if (RabbitMqKinds.STREAM.equals(subscription.kind())) {
            throw StreamReader.refused("A stream keeps its messages: browse it.");
        }
        if (!isQueue(subscription) || subscription.path().segments().size() != 2) {
            throw RabbitMqErrors.invalid("A peek is at a queue, named by its virtual host and its name.");
        }
        Deadline deadline = Deadlines.current(cluster.options());
        return cluster.call(deadline, () -> new QueuePeek(cluster, connections, subscription, request, deadline).run());
    }

    private StreamReader reader(ResourceId stream) {
        return new StreamReader(
                cluster, stream, connections, false, ReceiverOptions.browse(Optional.empty()), firstOffsets);
    }

    @Override
    public Partial<Total> count(ResourceId subscription, Scope scope, Optional<MessageFilter> filter) {
        if (filter.isPresent()) {
            throw StreamReader.refused(NO_FILTER_COUNT);
        }
        String kind = subscription.kind().value();
        boolean queue = RabbitMqKinds.CLASSIC_QUEUE.value().equals(kind)
                || RabbitMqKinds.QUORUM_QUEUE.value().equals(kind);
        if (!queue && !RabbitMqKinds.STREAM.value().equals(kind)) {
            throw RabbitMqErrors.invalid("Messages are in a queue or a stream, not in " + kind + ".");
        }
        if (subscription.path().segments().size() != 2) {
            throw RabbitMqErrors.invalid("A queue or a stream is named by its virtual host and its name.");
        }
        Deadline deadline = Deadlines.current(cluster.options());
        Total total = cluster.call(
                deadline,
                () -> queue
                        ? queueTotal(subscription, deadline)
                        : reader(subscription).total(deadline));
        return Partial.complete(total, List.of(RabbitMqCluster.CLUSTER));
    }

    /**
     * The ready messages of a queue: exact from a passive declare when nothing is unacknowledged, an estimate when
     * something is or when management cannot say, and management's sampled total when there is no AMQP endpoint.
     */
    private Total queueTotal(ResourceId queue, Deadline deadline) {
        String vhost = queue.path().segments().get(0);
        String name = queue.name();
        if (!hasDataEndpoint(cluster.spec())) {
            JsonNode info = queueInfo(cluster, vhost, name, deadline, MESSAGES_COUNT);
            return new Total(
                    Denominator.ALL, Count.estimate(info.path("messages").asLong(0)));
        }
        long ready = new AmqpCalls(connections, cluster.options().clock())
                .queueDeclarePassive(vhost, name, deadline)
                .getMessageCount();
        long unacknowledged;
        try {
            unacknowledged = queueInfo(cluster, vhost, name, deadline, MESSAGES_COUNT)
                    .path("messages_unacknowledged")
                    .asLong(0);
        } catch (BrokerException _) {
            // Management cannot say what is unacknowledged, so the ready count is only an estimate.
            return new Total(Denominator.ALL, Count.estimate(ready));
        }
        return new Total(
                Denominator.ALL, unacknowledged == 0 ? Count.exact(ready) : Count.estimate(ready + unacknowledged));
    }

    private static boolean hasDataEndpoint(ClusterSpec spec) {
        return spec.clusterEndpoints().stream().anyMatch(RabbitMqMessages::isData)
                || spec.nodes().stream()
                        .map(NodeSpec::endpoints)
                        .flatMap(List::stream)
                        .anyMatch(RabbitMqMessages::isData);
    }

    private static boolean isData(Endpoint endpoint) {
        return endpoint.plane() == Plane.DATA;
    }

    /** The management API's JSON for the queue or stream {@code name} of {@code vhost}. */
    static JsonNode queueInfo(RabbitMqCluster cluster, String vhost, String name, Deadline deadline, String operation) {
        return cluster.management()
                .get(queuePath(vhost, name), Map.of(), deadline, operation)
                .body();
    }

    static String queuePath(String vhost, String name) {
        return "/api/queues/" + segment(vhost) + "/" + segment(name);
    }

    static String segment(String value) {
        return URLEncoder.encode(value, StandardCharsets.UTF_8).replace("+", "%20");
    }

    @Override
    public Partial<Map<String, Long>> countBy(ResourceId subscription, Scope scope, MessageField field) {
        throw StreamReader.refused(NO_FIELD_COUNT);
    }

    /**
     * Publishes one message with the mandatory flag on a channel in confirm mode, after a passive declare of its
     * target, and waits for the confirm within the call's deadline. A message routed nowhere fails
     * {@code NOT_ROUTED}; a negative confirm fails {@code DESTINATION_FULL}.
     */
    @Override
    public SendReceipt send(SendTarget target, Scope scope, OutboundMessage message) {
        Deadline deadline = Deadlines.current(cluster.options());
        Route route = route(target);
        ResourceId destination = route.destination();
        if (destination.path().segments().size() != 2) {
            throw RabbitMqErrors.invalid("A queue, a stream or an exchange is named by its virtual host and its name.");
        }
        String vhost = destination.path().segments().get(0);
        boolean isExchange =
                RabbitMqKinds.EXCHANGE.value().equals(destination.kind().value());
        boolean isQueue = isQueue(destination.kind().value());
        if (target instanceof SendTarget.ToSubscription ? !isQueue : !(isExchange || isQueue)) {
            throw RabbitMqErrors.invalid(
                    "Messages are sent to an exchange, or to a queue or a stream, not to " + destination.kind() + ".");
        }
        AMQP.BasicProperties properties = MessageCodec.properties(message);
        byte[] body = MessageCodec.body(message);
        return cluster.call(deadline, () -> {
            declarePassive(vhost, route, isExchange, deadline);
            publish(vhost, route.exchange(), route.routingKey(), properties, body, destination, deadline);
            return new SendReceipt(message.headers().id(), Optional.empty(), Optional.empty(), false);
        });
    }

    /** Where a send goes: the destination, the exchange to publish to and the routing key. */
    private record Route(ResourceId destination, String exchange, String routingKey) {}

    private static Route route(SendTarget target) {
        return switch (target) {
            case SendTarget.ToSubscription(var subscription) -> new Route(subscription, "", subscription.name());
            case SendTarget.ToDestination(var destination, var key, var partition) -> {
                if (partition.isPresent()) {
                    throw RabbitMqErrors.invalid("A RabbitMQ destination has no partitions to send to.");
                }
                String exchange = DEFAULT_EXCHANGE_ID.equals(destination.name()) ? "" : destination.name();
                yield new Route(destination, exchange, key.orElse(""));
            }
        };
    }

    /** Checks, before anything is published, that the exchange or the queue the send names exists. */
    private void declarePassive(String vhost, Route route, boolean isExchange, Deadline deadline) {
        AmqpCalls calls = new AmqpCalls(connections, cluster.options().clock());
        if (!isExchange) {
            calls.queueDeclarePassive(vhost, route.destination().name(), deadline);
        } else if (!route.exchange().isEmpty()) {
            calls.exchangeDeclarePassive(vhost, route.exchange(), deadline);
        }
    }

    private static boolean isQueue(String kind) {
        return RabbitMqKinds.CLASSIC_QUEUE.value().equals(kind)
                || RabbitMqKinds.QUORUM_QUEUE.value().equals(kind)
                || RabbitMqKinds.STREAM.value().equals(kind);
    }

    private void publish(
            String vhost,
            String exchange,
            String routingKey,
            AMQP.BasicProperties properties,
            byte[] body,
            ResourceId destination,
            Deadline deadline) {
        Connection connection = connections.connection(vhost, deadline);
        Channel channel;
        try {
            channel = connection.createChannel();
        } catch (IOException e) {
            throw RabbitMqErrors.fromIo(e, false);
        }
        AtomicBoolean returned = new AtomicBoolean();
        try {
            channel.confirmSelect();
            channel.addReturnListener(r -> returned.set(true));
            channel.basicPublish(exchange, routingKey, true, properties, body);
            long millis =
                    Math.max(1, deadline.remaining(cluster.options().clock()).toMillis());
            if (!channel.waitForConfirms(millis)) {
                throw RabbitMqErrors.nacked(Optional.of(destination));
            }
        } catch (IOException e) {
            throw RabbitMqErrors.fromIo(e, true);
        } catch (TimeoutException _) {
            throw Deadlines.exceeded(RabbitMqCluster.CLUSTER, Dispatch.IN_DOUBT);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw Deadlines.cancelled(RabbitMqCluster.CLUSTER, e);
        } finally {
            closeQuietly(channel);
        }
        if (returned.get()) {
            throw new BrokerException(
                    Status.FAILED_PRECONDITION,
                    ErrorInfo.of(ErrorReasons.NOT_ROUTED, Map.of(ErrorReasons.RESOURCE, destination.format())),
                    Dispatch.REJECTED,
                    null,
                    "RabbitMQ took the message and no queue received it: the exchange has no binding for the routing key.");
        }
    }

    private static void closeQuietly(Channel channel) {
        try {
            if (channel.isOpen()) {
                channel.close();
            }
        } catch (IOException | TimeoutException | ShutdownSignalException _) {
            // The channel is gone either way.
        }
    }

    /** Moves the first messages of a queue to another queue of its virtual host; every other action is refused. */
    @Override
    public Partial<BulkOutcome> bulk(ResourceId subscription, Scope scope, Selection selection, MessageAction action) {
        Relay relay = relay(subscription, selection, action);
        Deadline deadline = Deadlines.current(cluster.options());
        BulkOutcome outcome = cluster.call(deadline, () -> {
            QueueSettings target = QueueSettings.read(cluster, relay.target(), deadline, RelayPlan.OPERATION);
            // What is only sampled is the size in bytes, and what the consumers of a quorum queue hold. A sample from
            // before the last messages would say that there is too much room.
            boolean limited = target.has("max-length-bytes") || target.quorum() && target.has("max-length");
            boolean sampled = limited && awaitSample(relay.target(), target.dropsOldest(), deadline);
            RelayPlan plan = plan(relay, sampled, deadline);
            return new QueueRelay(
                            connections,
                            plan.requireAllowed(),
                            QueueLeader.of(cluster, relay.source(), deadline, RelayPlan.OPERATION),
                            deadline,
                            cluster.options().clock())
                    .run();
        });
        return Partial.complete(outcome, List.of(RabbitMqCluster.CLUSTER));
    }

    @Override
    public BulkPreview preview(ResourceId subscription, Scope scope, Selection selection, MessageAction action) {
        Relay relay = relay(subscription, selection, action);
        Deadline deadline = Deadlines.current(cluster.options());
        return cluster.call(deadline, () -> plan(relay, false, deadline).preview());
    }

    private record Relay(ResourceId source, ResourceId target, long maximum) {}

    /** What the arguments ask for, or a refusal before any call to the broker. */
    private static Relay relay(ResourceId source, Selection selection, MessageAction action) {
        if (!(action instanceof MessageAction.Move(ResourceId target))
                || !(selection instanceof Selection.All all)
                || all.producedAtOrBefore().isPresent()
                || !isQueue(source)
                || !isQueue(target)) {
            throw StreamReader.refused(NO_BULK);
        }
        if (all.maximum().isEmpty()) {
            throw RabbitMqErrors.invalid(
                    "Give a maximum: a queue that is still being published to would never be finished.");
        }
        if (source.path().segments().size() != 2 || target.path().segments().size() != 2) {
            throw RabbitMqErrors.invalid("A queue is named by its virtual host and its name.");
        }
        if (!source.path().segments().getFirst().equals(target.path().segments().getFirst())) {
            throw RabbitMqErrors.invalid("Both queues must be in the same virtual host.");
        }
        if (source.name().equals(target.name())) {
            throw RabbitMqErrors.invalid("The target is the queue the messages are in.");
        }
        return new Relay(source, target, all.maximum().getAsLong());
    }

    private static boolean isQueue(ResourceId resource) {
        return RabbitMqKinds.CLASSIC_QUEUE.equals(resource.kind())
                || RabbitMqKinds.QUORUM_QUEUE.equals(resource.kind());
    }

    private RelayPlan plan(Relay relay, boolean sampled, Deadline deadline) {
        return RelayPlan.read(cluster, connections, relay.source(), relay.target(), relay.maximum(), sampled, deadline);
    }

    /**
     * Waits for figures from now. A target that refuses can do without them: it is asked once, and false says that the
     * figures are not from now.
     */
    private boolean awaitSample(ResourceId target, boolean required, Deadline deadline) {
        Clock clock = cluster.options().clock();
        Instant since = clock.instant();
        Deadline longest = Deadline.after(LONGEST_SAMPLE, clock);
        if (!required) {
            return RelayPlan.sampledNow(cluster, connections, target, since, deadline);
        }
        while (!RelayPlan.sampledNow(cluster, connections, target, since, deadline)) {
            if (longest.expired(clock) || deadline.remaining(clock).compareTo(SAMPLE_WAIT.multipliedBy(4)) <= 0) {
                throw RabbitMqErrors.precondition(
                        ErrorReasons.DESTINATION_FULL,
                        "The room in the target cannot be told, because its messages change or its consumers hold some,"
                                + " and it drops its oldest messages when it is full. A deadline of "
                                + ENOUGH_TO_SAMPLE.toSeconds()
                                + " seconds is enough when only its consumers are the reason; otherwise stop who"
                                + " publishes to it.");
            }
            try {
                Thread.sleep(SAMPLE_WAIT);
            } catch (InterruptedException e) {
                throw Deadlines.cancelled(RabbitMqCluster.CLUSTER, e);
            }
        }
        return true;
    }

    @Override
    public void close() {
        connections.close();
    }
}
