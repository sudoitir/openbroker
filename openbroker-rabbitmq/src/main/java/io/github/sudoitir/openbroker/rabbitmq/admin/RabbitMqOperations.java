package io.github.sudoitir.openbroker.rabbitmq.admin;

import io.github.sudoitir.openbroker.BrokerException;
import io.github.sudoitir.openbroker.Deadline;
import io.github.sudoitir.openbroker.ErrorReasons;
import io.github.sudoitir.openbroker.NodeOutcome;
import io.github.sudoitir.openbroker.Partial;
import io.github.sudoitir.openbroker.Status;
import io.github.sudoitir.openbroker.messaging.Count;
import io.github.sudoitir.openbroker.model.Attributes;
import io.github.sudoitir.openbroker.model.KindId;
import io.github.sudoitir.openbroker.model.ResourceId;
import io.github.sudoitir.openbroker.model.Scope;
import io.github.sudoitir.openbroker.operation.AttributeChange;
import io.github.sudoitir.openbroker.operation.Estimate;
import io.github.sudoitir.openbroker.operation.EtagBasis;
import io.github.sudoitir.openbroker.operation.Operation;
import io.github.sudoitir.openbroker.operation.OperationResult;
import io.github.sudoitir.openbroker.operation.Operations;
import io.github.sudoitir.openbroker.operation.Precondition;
import io.github.sudoitir.openbroker.operation.PreconditionEnforcement;
import io.github.sudoitir.openbroker.operation.Preview;
import io.github.sudoitir.openbroker.support.Deadlines;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import tools.jackson.databind.JsonNode;

/**
 * {@link Operations}: previews and executes the verbs of each kind, with etags that name the state acted on. The
 * management API has no conditional request, so every precondition is checked before the change
 * ({@link PreconditionEnforcement#CHECKED_BEFORE}) against a fresh read, and RabbitMQ exposes no incarnation, so
 * every etag is {@link EtagBasis#CONFIGURATION}: a resource deleted and created again the same is not told apart.
 */
final class RabbitMqOperations implements Operations {

    private static final String MESSAGES = "{message}";
    private static final String MESSAGE_COUNT = "messages";
    private static final Set<KindId> CREATE = Set.of(
            RabbitMqKinds.VHOST,
            RabbitMqKinds.EXCHANGE,
            RabbitMqKinds.CLASSIC_QUEUE,
            RabbitMqKinds.QUORUM_QUEUE,
            RabbitMqKinds.STREAM,
            RabbitMqKinds.BINDING,
            RabbitMqKinds.EXCHANGE_BINDING,
            RabbitMqKinds.POLICY,
            RabbitMqKinds.OPERATOR_POLICY,
            RabbitMqKinds.PERMISSION,
            RabbitMqKinds.TOPIC_PERMISSION);
    private static final Set<KindId> UPDATE = Set.of(
            RabbitMqKinds.VHOST,
            RabbitMqKinds.POLICY,
            RabbitMqKinds.OPERATOR_POLICY,
            RabbitMqKinds.PERMISSION,
            RabbitMqKinds.TOPIC_PERMISSION);
    private static final Set<KindId> PURGE = Set.of(RabbitMqKinds.CLASSIC_QUEUE, RabbitMqKinds.QUORUM_QUEUE);

    private final RabbitMqCluster cluster;
    /** How long a look at the messages may take away from the operation itself. */
    private static final Duration LOOK = Duration.ofSeconds(3);

    /**
     * How long until management shows what a stream held before: the broker counts every 5 seconds, and management asks it
     * every 5 seconds, by the default of {@code collect_statistics_interval}.
     */
    private static final Duration SAMPLED = Duration.ofSeconds(11);

    private final Writes writes;
    private final QueueDepth.Reader depths;
    private final Duration sampled;

    RabbitMqOperations(RabbitMqCluster cluster, QueueDepth.Reader depths) {
        this(cluster, depths, SAMPLED);
    }

    /** With another time than {@link #SAMPLED}, for a management that is not behind. */
    RabbitMqOperations(RabbitMqCluster cluster, QueueDepth.Reader depths, Duration sampled) {
        this.sampled = sampled;
        this.cluster = cluster;
        this.depths = depths;
        this.writes = new Writes(cluster);
    }

    /** What an operation acts on, read once: the object, its etag and what the change would do. */
    private record Plan(
            Optional<JsonNode> current,
            String etag,
            List<AttributeChange> diff,
            Estimate estimate,
            Optional<QueueDepth> depth) {}

    @Override
    public Preview preview(ResourceId resource, Operation operation, Scope scope) {
        Deadline deadline = Deadlines.current(cluster.options());
        return cluster.call(deadline, () -> {
            Plan plan = plan(resource, operation, deadline);
            return new Preview(
                    plan.diff(),
                    Set.of(),
                    plan.estimate(),
                    plan.etag(),
                    EtagBasis.CONFIGURATION,
                    PreconditionEnforcement.CHECKED_BEFORE);
        });
    }

    @Override
    public Partial<OperationResult> execute(
            ResourceId resource, Operation operation, Scope scope, Precondition precondition) {
        Deadline deadline = Deadlines.current(cluster.options());
        try {
            OperationResult result = cluster.call(deadline, () -> run(resource, operation, precondition, deadline));
            return new Partial<>(result, Map.of(RabbitMqCluster.CLUSTER, NodeOutcome.APPLIED), Map.of());
        } catch (BrokerException e) {
            BrokerException failure = e.at(RabbitMqCluster.CLUSTER);
            return new Partial<>(
                    OperationResult.done(),
                    Map.of(RabbitMqCluster.CLUSTER, outcome(failure)),
                    Map.of(RabbitMqCluster.CLUSTER, failure));
        }
    }

    private static NodeOutcome outcome(BrokerException failure) {
        return switch (failure.dispatch()) {
            case IN_DOUBT -> NodeOutcome.IN_DOUBT;
            case NOT_SENT -> NodeOutcome.SKIPPED;
            default -> NodeOutcome.FAILED;
        };
    }

    private OperationResult run(ResourceId id, Operation operation, Precondition precondition, Deadline deadline) {
        Plan plan = plan(id, operation, deadline);
        if (precondition instanceof Precondition.IfMatch(String etag) && !etag.equals(plan.etag())) {
            throw Writes.refused(
                    Status.FAILED_PRECONDITION,
                    ErrorReasons.PRECONDITION_FAILED,
                    id + " changed since the preview; preview it again.");
        }
        switch (operation) {
            case Operation.Create(Attributes attributes) -> writes.put(id, attributes.asMap(), deadline);
            case Operation.Update(Attributes patch) -> {
                Map<String, Object> merged = new LinkedHashMap<>(
                        Writes.attributes(id.kind(), plan.current().orElseThrow()));
                merged.putAll(patch.asMap());
                writes.put(id, merged, deadline);
            }
            case Operation.Delete delete -> delete(id, delete, plan, deadline);
            case Operation.Purge _ -> {
                writes.purge(id, deadline);
                return switch (plan.depth().orElseThrow().ready()) {
                    case Count.Exact(long count) -> OperationResult.affected(count);
                    // A sample can be from before the messages came, so its 0 says nothing.
                    case Count.Estimate(long count) when count > 0 -> OperationResult.affected(count);
                    default -> OperationResult.done();
                };
            }
            case Operation.Close _ -> writes.delete(id, Map.of(), deadline);
            default -> throw unsupported(id, operation);
        }
        return OperationResult.done();
    }

    private void delete(ResourceId id, Operation.Delete delete, Plan plan, Deadline deadline) {
        KindId kind = id.kind();
        Map<String, String> query = Map.of();
        if (Writes.isQueue(kind)) {
            query = queueConditions(id, delete, plan, deadline);
        } else if (kind.equals(RabbitMqKinds.EXCHANGE)) {
            query = exchangeConditions(id, delete, deadline);
        } else if (kind.equals(RabbitMqKinds.VHOST)
                && delete.ifEmpty()
                && !writes.queues(id.name(), deadline).isEmpty()) {
            throw Writes.refused(Status.FAILED_PRECONDITION, ErrorReasons.HAS_CHILDREN, id + " holds queues.");
        } else if (kind.equals(RabbitMqKinds.TOPIC_PERMISSION) && writes.topicPermissions(id, deadline) > 1) {
            throw Writes.refused(
                    Status.UNIMPLEMENTED,
                    ErrorReasons.NOT_SUPPORTED,
                    "RabbitMQ removes all of a user's topic permissions in a virtual host at once, and " + id
                            + " is not the only one.");
        }
        writes.delete(id, query, deadline);
    }

    /** Checks what the broker does not, and gives the flags for what it does. */
    private Map<String, String> queueConditions(ResourceId id, Operation.Delete delete, Plan plan, Deadline deadline) {
        QueueDepth depth = plan.depth().orElseThrow();
        boolean classic = id.kind().equals(RabbitMqKinds.CLASSIC_QUEUE);
        if (delete.ifEmpty()) {
            if (id.kind().equals(RabbitMqKinds.STREAM) && depth.asked() && isNone(depth.all())) {
                depth = lookAgain(id, delete, deadline);
            }
            // Without an answer from a classic queue itself, the broker still checks the ready messages.
            if (!classic || depth.asked() || depth.consumers() || isSome(depth.all())) {
                requireEmpty(id, depth);
            }
        }
        if (classic) {
            // The broker's if-empty does not see the messages that somebody holds, so it is not enough alone.
            return Map.of(
                    "if-empty", Boolean.toString(delete.ifEmpty()),
                    "if-unused", Boolean.toString(!delete.disconnectConsumers()));
        }
        // It refuses both flags for a quorum queue, and takes no notice of them for a stream.
        if (!delete.disconnectConsumers()
                && (depth.consumers()
                        || plan.current().orElseThrow().path("consumers").asLong(0) > 0)) {
            throw Writes.refused(Status.FAILED_PRECONDITION, ErrorReasons.HAS_CONSUMERS, id + " has consumers.");
        }
        return Map.of();
    }

    private static boolean isSome(Count count) {
        return count instanceof Count.Exact(long exact) && exact > 0
                || count instanceof Count.Estimate(long about) && about > 0;
    }

    private static boolean isNone(Count count) {
        return count instanceof Count.Exact(long exact) && exact == 0
                || count instanceof Count.Estimate(long about) && about == 0;
    }

    /**
     * A stream that delivers nothing can be empty or silent, and its sample can be from before the messages. What it held
     * at the first look is in a sample that is taken {@link #SAMPLED} later, whoever answers. What came since may not be in
     * it, so the stream has to be read again as well.
     */
    private QueueDepth lookAgain(ResourceId id, Operation.Delete delete, Deadline deadline) {
        Clock clock = cluster.options().clock();
        if (deadline.remaining(clock).compareTo(sampled.plusSeconds(2)) < 0) {
            throw Writes.refused(
                    Status.FAILED_PRECONDITION,
                    ErrorReasons.PRECONDITION_FAILED,
                    "It takes " + sampled.toSeconds() + " seconds to tell whether " + id
                            + " is empty. Give the call a deadline of at least 20 seconds, or delete it"
                            + " without the condition.");
        }
        try {
            Thread.sleep(sampled);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw Deadlines.cancelled(RabbitMqCluster.CLUSTER, e);
        }
        JsonNode sample = writes.read(id, deadline)
                .orElseThrow(
                        () -> RabbitMqErrors.fromStatus(404, "operation on " + id, Writes.objectPath(id), "", false));
        QueueKinds.require(id, sample);
        QueueDepth later = QueueDepth.sampled(sample);
        if (!isNone(later.all())) {
            return later;
        }
        QueueDepth now = depth(id, delete, sample, deadline);
        return now.asked() && isNone(now.all()) ? new QueueDepth(Count.exact(0), Count.exact(0), false, true) : now;
    }

    /** Refuses unless the queue is proven to be empty: what is not known may be messages. */
    private static void requireEmpty(ResourceId id, QueueDepth depth) {
        if (depth.all() instanceof Count.Exact(long count) && count == 0 && !depth.consumers()) {
            return;
        }
        if (isSome(depth.all())) {
            throw Writes.refused(Status.FAILED_PRECONDITION, ErrorReasons.NOT_EMPTY, id + " holds messages.");
        }
        if (depth.consumers()) {
            throw Writes.refused(
                    Status.FAILED_PRECONDITION,
                    ErrorReasons.HAS_CONSUMERS,
                    id + " has consumers, and RabbitMQ says only seconds later what they hold. Stop them first.");
        }
        String why = depth.all() instanceof Count.Unavailable(String reason)
                ? reason
                : depth.asked()
                        ? "Its messages were taken a moment ago, and somebody may hold them. Try again in some seconds."
                        : "Without an answer over AMQP there is only management's sample, which can be from before the"
                                + " last messages. Delete it without the condition if it may be lost.";
        throw Writes.refused(
                Status.FAILED_PRECONDITION,
                ErrorReasons.PRECONDITION_FAILED,
                "It cannot be told whether " + id + " is empty. " + why);
    }

    /** What the queue holds now, or management's sample when the queue cannot be asked. */
    private QueueDepth depth(ResourceId id, Operation operation, JsonNode current, Deadline deadline) {
        if (id.kind().equals(RabbitMqKinds.STREAM)
                && !(operation instanceof Operation.Delete delete && delete.ifEmpty())) {
            // A stream has to be read to be sure, which is worth it only when the delete depends on it.
            return QueueDepth.sampled(current);
        }
        Clock clock = cluster.options().clock();
        Deadline look = Deadline.after(LOOK, clock);
        try {
            return depths.read(id, look.at().isBefore(deadline.at()) ? look : deadline);
        } catch (BrokerException _) {
            return QueueDepth.sampled(current);
        }
    }

    private Map<String, String> exchangeConditions(ResourceId id, Operation.Delete delete, Deadline deadline) {
        List<String> path = id.path().segments();
        if (path.get(1).startsWith("amq.")) {
            throw Writes.refused(
                    Status.FAILED_PRECONDITION,
                    ErrorReasons.PRECONDITION_FAILED,
                    path.get(1) + " is built in and stays.");
        }
        if (delete.ifEmpty() && writes.bindingsFrom(path.get(0), path.get(1), deadline) > 0) {
            throw Writes.refused(Status.FAILED_PRECONDITION, ErrorReasons.HAS_CHILDREN, id + " has bindings.");
        }
        return Map.of("if-unused", Boolean.toString(delete.ifEmpty()));
    }

    private Plan plan(ResourceId id, Operation operation, Deadline deadline) {
        KindId kind = id.kind();
        check(id, operation);
        Optional<JsonNode> current = writes.read(id, deadline);
        if (current.isEmpty() && !(operation instanceof Operation.Create)) {
            if (kind.equals(RabbitMqKinds.SHOVEL)
                    && writes.staticShovel(id.path().segments().get(0), id.name(), deadline)) {
                throw Writes.refused(
                        Status.FAILED_PRECONDITION,
                        ErrorReasons.PRECONDITION_FAILED,
                        id + " comes from the node's configuration; remove it there.");
            }
            throw RabbitMqErrors.fromStatus(404, "operation on " + id, Writes.objectPath(id), "", false);
        }
        if (Writes.isQueue(kind) && !(operation instanceof Operation.Create)) {
            QueueKinds.require(id, current.orElseThrow());
        }
        Map<String, Object> before =
                current.map(json -> Writes.attributes(kind, json)).orElse(Map.of());
        Optional<QueueDepth> depth =
                Writes.isQueue(kind) && (operation instanceof Operation.Delete || operation instanceof Operation.Purge)
                        ? current.map(json -> depth(id, operation, json, deadline))
                        : Optional.empty();
        Count messages = depth.map(QueueDepth::all).orElse(Count.estimate(0));
        List<AttributeChange> diff = new ArrayList<>();
        switch (operation) {
            case Operation.Create(Attributes attributes) ->
                attributes.asMap().forEach((k, v) -> diff.add(change(k, before.get(k), v)));
            case Operation.Update(Attributes patch) ->
                patch.asMap().forEach((k, v) -> {
                    if (!v.equals(before.get(k))) {
                        diff.add(change(k, before.get(k), v));
                    }
                });
            case Operation.Delete _ -> before.forEach((k, v) -> diff.add(change(k, v, null)));
            default -> {
                // A purge and a close change no attribute.
            }
        }
        if (kind.equals(RabbitMqKinds.VHOST) && operation instanceof Operation.Delete) {
            messages = Count.estimate(writes.queues(id.name(), deadline).stream()
                    .mapToLong(q -> q.path(MESSAGE_COUNT).asLong(0))
                    .sum());
        }
        Count count =
                switch (operation) {
                    case Operation.Delete _ -> estimate(messages);
                    case Operation.Purge _ -> estimate(depth.orElseThrow().ready());
                    default -> Count.exact(0);
                };
        return new Plan(current, Writes.etag(id, current), diff, new Estimate(count, MESSAGES), depth);
    }

    /** Messages come and go between a preview and the operation, so no count of a preview is exact. */
    private static Count estimate(Count count) {
        return count instanceof Count.Exact(long value) ? Count.estimate(value) : count;
    }

    private static AttributeChange change(String key, Object before, Object after) {
        return new AttributeChange(key, Optional.ofNullable(before), Optional.ofNullable(after));
    }

    /** Refuses, without a call, a verb the kind does not offer. */
    private static void check(ResourceId id, Operation operation) {
        KindId kind = id.kind();
        boolean allowed =
                switch (operation) {
                    case Operation.Create _ -> CREATE.contains(kind);
                    case Operation.Update _ -> UPDATE.contains(kind);
                    case Operation.Delete _ -> CREATE.contains(kind) || kind.equals(RabbitMqKinds.SHOVEL);
                    case Operation.Purge _ -> PURGE.contains(kind);
                    case Operation.Close _ -> kind.equals(RabbitMqKinds.CONNECTION);
                    default -> false;
                };
        if (!allowed) {
            throw unsupported(id, operation);
        }
        if (operation instanceof Operation.Update(Attributes patch) && patch.isEmpty()) {
            throw RabbitMqErrors.invalid("An update of " + id + " names no attribute.");
        }
    }

    private static BrokerException unsupported(ResourceId id, Operation operation) {
        String why =
                switch (operation) {
                    case Operation.Purge _
                    when id.kind().equals(RabbitMqKinds.STREAM) ->
                        "a stream keeps its messages until retention removes them";
                    case Operation.Pause _ -> "RabbitMQ has no pause";
                    case Operation.Resume _ -> "RabbitMQ has no pause to resume from";
                    case Operation.Seek _ -> "a stream's offsets are kept by the client over AMQP 0-9-1";
                    case Operation.Truncate _ -> "streams are truncated by retention only";
                    case Operation.Reassign _ -> "the management API has no per-queue call to move members";
                    case Operation.ElectLeader _ -> "the management API has no per-queue call to elect a leader";
                    case Operation.Resolve _ -> "RabbitMQ has no in-doubt transactions to resolve";
                    default -> "the kind does not offer it";
                };
        return Writes.refused(
                Status.UNIMPLEMENTED,
                ErrorReasons.NOT_SUPPORTED,
                operation.getClass().getSimpleName() + " is not supported on " + id.kind() + ": " + why + ".");
    }
}
