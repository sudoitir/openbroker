package io.github.sudoitir.openbroker.activemq.internal.admin;

import io.github.sudoitir.openbroker.BrokerException;
import io.github.sudoitir.openbroker.Deadline;
import io.github.sudoitir.openbroker.Dispatch;
import io.github.sudoitir.openbroker.ErrorInfo;
import io.github.sudoitir.openbroker.ErrorReasons;
import io.github.sudoitir.openbroker.NodeId;
import io.github.sudoitir.openbroker.NodeOutcome;
import io.github.sudoitir.openbroker.Partial;
import io.github.sudoitir.openbroker.Status;
import io.github.sudoitir.openbroker.activemq.ActiveMqKinds;
import io.github.sudoitir.openbroker.activemq.JolokiaRequest;
import io.github.sudoitir.openbroker.activemq.JolokiaResponse;
import io.github.sudoitir.openbroker.activemq.internal.Names;
import io.github.sudoitir.openbroker.activemq.internal.Refusals;
import io.github.sudoitir.openbroker.activemq.internal.Selectors;
import io.github.sudoitir.openbroker.activemq.internal.Unimplemented;
import io.github.sudoitir.openbroker.activemq.internal.jolokia.JolokiaErrors;
import io.github.sudoitir.openbroker.activemq.internal.jolokia.MBeans;
import io.github.sudoitir.openbroker.activemq.internal.jolokia.NodeJolokia;
import io.github.sudoitir.openbroker.messaging.Count;
import io.github.sudoitir.openbroker.model.Attributes;
import io.github.sudoitir.openbroker.model.KindId;
import io.github.sudoitir.openbroker.model.ResourceId;
import io.github.sudoitir.openbroker.model.Scope;
import io.github.sudoitir.openbroker.model.StandardAttributes;
import io.github.sudoitir.openbroker.model.Verb;
import io.github.sudoitir.openbroker.operation.Estimate;
import io.github.sudoitir.openbroker.operation.EtagBasis;
import io.github.sudoitir.openbroker.operation.Operation;
import io.github.sudoitir.openbroker.operation.OperationResult;
import io.github.sudoitir.openbroker.operation.Operations;
import io.github.sudoitir.openbroker.operation.Precondition;
import io.github.sudoitir.openbroker.operation.PreconditionEnforcement;
import io.github.sudoitir.openbroker.operation.Preview;
import io.github.sudoitir.openbroker.support.Deadlines;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import org.jspecify.annotations.Nullable;
import tools.jackson.databind.JsonNode;

/**
 * Creates, deletes and purges the broker's destinations and subscriptions, and closes connections, on the live
 * node of each store group the scope names. The broker answers a create of an existing destination and a delete of a missing one with success, so
 * each is read first to report that nothing changed. Etags name no incarnation (ADR-0034): they hold whether the
 * resource exists and, for an operation that destroys messages, how many it holds.
 */
public final class ActiveMqOperations implements Operations {

    private static final String RESOURCE = "resource";
    private static final String MESSAGE = "message";

    private final Cluster cluster;

    ActiveMqOperations(Cluster cluster) {
        this.cluster = cluster;
    }

    /** What an operation acts on, read once. */
    private record State(@Nullable String mbean, @Nullable JsonNode attributes) {

        boolean present() {
            return attributes != null;
        }

        long num(String attribute) {
            return ListRows.num(attributes, attribute);
        }
    }

    @Override
    public Preview preview(ResourceId resource, Operation operation, Scope scope) {
        requireSupported(resource, operation);
        Deadline deadline = Deadlines.current(cluster.options());
        List<Cluster.Live> lives = cluster.live(deadline, cluster.context().nodes(scope));
        List<State> states = new ArrayList<>();
        boolean complete = true;
        for (Cluster.Live live : lives) {
            Cluster.Management management = live.management();
            if (management == null) {
                complete = false;
                continue;
            }
            states.add(state(new NodeJolokia(management.client(), () -> deadline), resource));
        }
        if (states.isEmpty()) {
            throw lives.getFirst().failure();
        }
        long amount = 0;
        for (State state : states) {
            amount += amount(resource, operation, state);
        }
        String unit = counts(resource, operation) ? MESSAGE : RESOURCE;
        Estimate estimate = new Estimate(complete ? Count.exact(amount) : Count.estimate(amount), unit);
        return new Preview(
                List.of(),
                Set.of(),
                estimate,
                etag(resource, operation, states),
                EtagBasis.CONFIGURATION,
                PreconditionEnforcement.CHECKED_BEFORE);
    }

    /** Whether the operation's estimate counts messages: a delete of a queue and a purge destroy them. */
    private static boolean counts(ResourceId resource, Operation operation) {
        return operation instanceof Operation.Purge || (operation instanceof Operation.Delete && isQueue(resource));
    }

    /** What one broker's operation would affect: its messages, or one resource (none when the change is a no-op). */
    private static long amount(ResourceId resource, Operation operation, State state) {
        if (counts(resource, operation)) {
            return state.num("QueueSize");
        }
        if (operation instanceof Operation.Create) {
            return state.present() ? 0 : 1;
        }
        return state.present() ? 1 : 0;
    }

    @Override
    public Partial<OperationResult> execute(
            ResourceId resource, Operation operation, Scope scope, Precondition precondition) {
        requireSupported(resource, operation);
        Deadline deadline = Deadlines.current(cluster.options());
        List<Cluster.Live> lives = cluster.live(deadline, cluster.context().nodes(scope));
        Map<NodeId, NodeOutcome> outcomes = new LinkedHashMap<>();
        Map<NodeId, BrokerException> failures = new LinkedHashMap<>();
        List<OperationResult> results = new ArrayList<>();
        Precondition each = precondition;
        if (lives.size() > 1 && precondition instanceof Precondition.IfMatch(String expected)) {
            // One etag stands for every broker the call reaches, so it is checked once, before any is changed.
            try {
                List<State> states = new ArrayList<>();
                for (Cluster.Live live : lives) {
                    if (live.management() != null) {
                        states.add(state(new NodeJolokia(live.management().client(), () -> deadline), resource));
                    }
                }
                if (!etag(resource, operation, states).equals(expected)) {
                    throw new BrokerException(
                            Status.FAILED_PRECONDITION,
                            ErrorInfo.of(ErrorReasons.PRECONDITION_FAILED),
                            Dispatch.NOT_SENT,
                            null,
                            resource + " changed since it was previewed; preview it again.");
                }
            } catch (BrokerException e) {
                for (Cluster.Live live : lives) {
                    live.nodes().forEach(n -> {
                        outcomes.put(n.id(), NodeOutcome.FAILED);
                        failures.put(n.id(), e.at(n.id()));
                    });
                }
                return new Partial<>(OperationResult.done(), outcomes, failures);
            }
            each = Precondition.none();
        }
        for (Cluster.Live live : lives) {
            Cluster.Management management = live.management();
            if (management == null) {
                live.nodes().forEach(n -> {
                    outcomes.put(n.id(), NodeOutcome.FAILED);
                    failures.put(n.id(), live.failure().at(n.id()));
                });
                continue;
            }
            NodeId node = management.node().id();
            try {
                NodeJolokia jolokia = new NodeJolokia(management.client(), () -> deadline);
                results.add(run(resource, operation, each, jolokia));
                outcomes.put(node, NodeOutcome.APPLIED);
            } catch (BrokerException e) {
                outcomes.put(node, e.dispatch() == Dispatch.IN_DOUBT ? NodeOutcome.IN_DOUBT : NodeOutcome.FAILED);
                failures.put(node, e.at(node));
            }
        }
        return new Partial<>(combine(results), outcomes, failures);
    }

    /** The result of the same operation on several brokers: what it affected in all, or that nothing changed. */
    private static OperationResult combine(List<OperationResult> results) {
        if (results.isEmpty()) {
            return OperationResult.done();
        }
        if (results.size() == 1) {
            return results.getFirst();
        }
        if (results.stream().anyMatch(r -> r.affected().isPresent())) {
            return OperationResult.affected(
                    results.stream().mapToLong(r -> r.affected().orElse(0)).sum());
        }
        return results.stream().allMatch(OperationResult::alreadyInState)
                ? OperationResult.already()
                : OperationResult.done();
    }

    private OperationResult run(
            ResourceId resource, Operation operation, Precondition precondition, NodeJolokia jolokia) {
        State state = state(jolokia, resource);
        if (precondition instanceof Precondition.IfMatch(String expected)
                && !etag(resource, operation, state).equals(expected)) {
            throw new BrokerException(
                    Status.FAILED_PRECONDITION,
                    ErrorInfo.of(ErrorReasons.PRECONDITION_FAILED),
                    Dispatch.NOT_SENT,
                    jolokia.node(),
                    resource + " changed since it was previewed; preview it again.");
        }
        KindId kind = resource.kind();
        String broker = jolokia.brokerName();
        String name = resource.name();
        return switch (operation) {
            case Operation.Create c -> create(resource, c, state, jolokia, broker);
            case Operation.Delete d -> delete(resource, d, state, jolokia, broker);
            case Operation.Purge p -> {
                requirePresent(resource, state, jolokia);
                JolokiaResponse removed = call(
                        jolokia,
                        JolokiaRequest.exec(state.mbean(), "removeMatchingMessages(java.lang.String)", ""),
                        "purge");
                yield OperationResult.affected(count(removed));
            }
            case Operation.Close c -> {
                String connection = connectionMBean(jolokia, broker, name);
                if (connection == null) {
                    yield OperationResult.already();
                }
                call(jolokia, JolokiaRequest.exec(connection, "stop()"), "close");
                yield OperationResult.done();
            }
            default -> throw Unimplemented.of(operation.getClass().getSimpleName() + " on " + kind);
        };
    }

    private OperationResult create(
            ResourceId resource, Operation.Create create, State state, NodeJolokia jolokia, String broker) {
        if (resource.kind().equals(ActiveMqKinds.DURABLE_SUBSCRIPTION)) {
            if (state.present()) {
                return OperationResult.already();
            }
            List<String> path = resource.path().segments();
            String selector = create.attributes()
                    .get(StandardAttributes.FILTER)
                    .map(Selectors::expression)
                    .filter(s -> !s.isEmpty())
                    .orElse(null);
            call(
                    jolokia,
                    JolokiaRequest.exec(
                            broker,
                            "createDurableSubscriber(java.lang.String,java.lang.String,java.lang.String,java.lang.String)",
                            path.get(1),
                            path.get(2),
                            path.get(0),
                            selector),
                    "createDurableSubscriber");
            return OperationResult.done();
        }
        if (state.present()) {
            return OperationResult.already();
        }
        String operation = isQueue(resource) ? "addQueue(java.lang.String)" : "addTopic(java.lang.String)";
        call(jolokia, JolokiaRequest.exec(broker, operation, resource.name()), operation);
        return OperationResult.done();
    }

    /** What a create must satisfy before anything is sent: the names and settings the broker can honour. */
    private static void requireCreatable(ResourceId resource, Operation.Create create) {
        if (resource.kind().equals(ActiveMqKinds.DURABLE_SUBSCRIPTION)) {
            requireOnly(create.attributes(), Set.of(StandardAttributes.FILTER.name()), "a durable subscription");
            if (resource.path().segments().size() != 3) {
                throw Refusals.invalid(
                        "A durable subscription is named by its topic, client id and subscription name: " + resource);
            }
            resource.path().segments().forEach(s -> Names.requireSimple("durable subscription", s));
            create.attributes().get(StandardAttributes.FILTER).ifPresent(Selectors::expression);
            return;
        }
        requireOnly(create.attributes(), Set.of(StandardAttributes.DURABLE.name()), "a destination");
        if (create.attributes().get(StandardAttributes.DURABLE).orElse(true) == Boolean.FALSE) {
            throw Refusals.invalid("ActiveMQ Classic creates destinations durable; a non-durable one cannot be made"
                    + " through management.");
        }
        Names.requireSimple(isQueue(resource) ? "queue" : "topic", resource.name());
    }

    private OperationResult delete(
            ResourceId resource, Operation.Delete delete, State state, NodeJolokia jolokia, String broker) {
        if (!state.present()) {
            return OperationResult.already();
        }
        KindId kind = resource.kind();
        if (kind.equals(ActiveMqKinds.DURABLE_SUBSCRIPTION)) {
            List<String> path = resource.path().segments();
            call(
                    jolokia,
                    JolokiaRequest.exec(
                            broker,
                            "destroyDurableSubscriber(java.lang.String,java.lang.String)",
                            path.get(1),
                            path.get(2)),
                    "destroyDurableSubscriber");
            return OperationResult.done();
        }
        if (delete.ifEmpty() && isQueue(resource) && state.num("QueueSize") > 0) {
            throw refused(
                    Status.FAILED_PRECONDITION,
                    ErrorReasons.NOT_EMPTY,
                    jolokia,
                    resource + " still holds " + state.num("QueueSize") + " messages.");
        }
        if (!delete.disconnectConsumers() && state.num("ConsumerCount") > 0) {
            throw refused(
                    Status.FAILED_PRECONDITION,
                    ErrorReasons.HAS_CONSUMERS,
                    jolokia,
                    resource + " has " + state.num("ConsumerCount") + " consumers attached.");
        }
        String operation = isQueue(resource) ? "removeQueue(java.lang.String)" : "removeTopic(java.lang.String)";
        call(jolokia, JolokiaRequest.exec(broker, operation, resource.name()), operation);
        return OperationResult.done();
    }

    private State state(NodeJolokia jolokia, ResourceId resource) {
        KindId kind = resource.kind();
        if (kind.equals(ActiveMqKinds.QUEUE) || kind.equals(ActiveMqKinds.TOPIC)) {
            Optional<String> mbean = isQueue(resource)
                    ? Destinations.queue(jolokia, resource.name())
                    : Destinations.topic(jolokia, resource.name());
            if (mbean.isEmpty()) {
                return new State(null, null);
            }
            return new State(
                    mbean.get(), Destinations.state(jolokia, mbean.get()).orElse(null));
        }
        if (kind.equals(ActiveMqKinds.DURABLE_SUBSCRIPTION)) {
            List<String> path = resource.path().segments();
            if (path.size() != 3) {
                throw Refusals.invalid(
                        "A durable subscription is named by its topic, client id and subscription name: " + resource);
            }
            for (Map.Entry<String, JsonNode> e :
                    ActiveMqResources.mbeans(kind, jolokia).entrySet()) {
                JsonNode a = e.getValue();
                if (path.get(0).equals(ListRows.text(a, "DestinationName"))
                        && path.get(1).equals(ListRows.text(a, "ClientId"))
                        && path.get(2).equals(ListRows.text(a, "SubscriptionName"))) {
                    return new State(e.getKey(), a);
                }
            }
            return new State(null, null);
        }
        String connection = connectionMBean(jolokia, jolokia.brokerName(), resource.name());
        return new State(
                connection,
                connection == null
                        ? null
                        : Destinations.state(jolokia, connection).orElse(null));
    }

    private static @Nullable String connectionMBean(NodeJolokia jolokia, String broker, String name) {
        for (String candidate : jolokia.search(MBeans.connectionsPattern(broker))) {
            if (name.equals(MBeans.keys(candidate).get("connectionName"))) {
                return candidate;
            }
        }
        return null;
    }

    private static String etag(ResourceId resource, Operation operation, State state) {
        return etag(resource, operation, List.of(state));
    }

    /** The etag of the states of every broker the operation reaches: whether any holds the resource, and its backlog. */
    private static String etag(ResourceId resource, Operation operation, List<State> states) {
        // A purge is not refused for a backlog that grew since the preview (the TCK holds that); a delete of a queue
        // is.
        boolean destroys = operation instanceof Operation.Delete && isQueue(resource);
        return Etags.of(
                resource.format(),
                operation.getClass().getSimpleName(),
                states.stream().anyMatch(State::present),
                destroys ? states.stream().mapToLong(s -> s.num("QueueSize")).sum() : "-");
    }

    private static boolean isQueue(ResourceId resource) {
        return resource.kind().equals(ActiveMqKinds.QUEUE);
    }

    private static void requireSupported(ResourceId resource, Operation operation) {
        Verb verb =
                switch (operation) {
                    case Operation.Create c -> Verb.CREATE;
                    case Operation.Delete d -> Verb.DELETE;
                    case Operation.Purge p -> Verb.PURGE;
                    case Operation.Close c -> Verb.CLOSE;
                    default -> throw Unimplemented.of(operation.getClass().getSimpleName() + " on " + resource.kind());
                };
        if (!Catalog.supports(resource.kind(), verb)) {
            throw Unimplemented.of(operation.getClass().getSimpleName() + " on " + resource.kind());
        }
        if (operation instanceof Operation.Create create) {
            requireCreatable(resource, create);
        }
    }

    private static void requireOnly(Attributes attributes, Set<String> allowed, String what) {
        List<String> unknown = new ArrayList<>();
        attributes.asMap().keySet().stream().filter(k -> !allowed.contains(k)).forEach(unknown::add);
        if (!unknown.isEmpty()) {
            throw Refusals.invalid("ActiveMQ Classic creates " + what + " with " + allowed
                    + " only; its other settings are the broker's policy, not a management call: " + unknown + ".");
        }
    }

    private static void requirePresent(ResourceId resource, State state, NodeJolokia jolokia) {
        if (!state.present()) {
            throw Destinations.gone(jolokia.node(), "resource", resource.name());
        }
    }

    private static BrokerException refused(Status status, String reason, NodeJolokia jolokia, String message) {
        return new BrokerException(status, ErrorInfo.of(reason), Dispatch.NOT_SENT, jolokia.node(), message);
    }

    static JolokiaResponse call(NodeJolokia jolokia, JolokiaRequest request, String what) {
        JolokiaResponse response = jolokia.single(request);
        if (!response.ok()) {
            throw JolokiaErrors.refusal(jolokia.node(), response, what);
        }
        return response;
    }

    /** The count an operation returns: a JSON number, or an error when the broker answered something else. */
    static long count(JolokiaResponse response) {
        JsonNode value = response.value();
        if (value == null || !value.isNumber()) {
            return 0L;
        }
        return value.asLong();
    }
}
