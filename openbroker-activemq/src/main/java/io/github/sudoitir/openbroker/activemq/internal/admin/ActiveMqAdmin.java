package io.github.sudoitir.openbroker.activemq.internal.admin;

import io.github.sudoitir.openbroker.BrokerException;
import io.github.sudoitir.openbroker.Deadline;
import io.github.sudoitir.openbroker.Dispatch;
import io.github.sudoitir.openbroker.ErrorInfo;
import io.github.sudoitir.openbroker.ErrorReasons;
import io.github.sudoitir.openbroker.Status;
import io.github.sudoitir.openbroker.access.Assessment;
import io.github.sudoitir.openbroker.activemq.JolokiaRequest;
import io.github.sudoitir.openbroker.activemq.JolokiaResponse;
import io.github.sudoitir.openbroker.activemq.internal.DeadLetters;
import io.github.sudoitir.openbroker.activemq.internal.Names;
import io.github.sudoitir.openbroker.activemq.internal.NodeHandle;
import io.github.sudoitir.openbroker.activemq.internal.QueueAdmin;
import io.github.sudoitir.openbroker.activemq.internal.Refusals;
import io.github.sudoitir.openbroker.activemq.internal.Unimplemented;
import io.github.sudoitir.openbroker.activemq.internal.jolokia.JolokiaClient;
import io.github.sudoitir.openbroker.activemq.internal.jolokia.JolokiaErrors;
import io.github.sudoitir.openbroker.activemq.internal.jolokia.NodeJolokia;
import io.github.sudoitir.openbroker.messaging.BulkOutcome;
import io.github.sudoitir.openbroker.messaging.MessageAction;
import io.github.sudoitir.openbroker.messaging.MessageRef;
import io.github.sudoitir.openbroker.model.ResourceId;
import io.github.sudoitir.openbroker.model.Scope;
import io.github.sudoitir.openbroker.support.Deadlines;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import org.jspecify.annotations.Nullable;
import tools.jackson.databind.JsonNode;

/**
 * What messaging asks of management, answered by the live broker's Jolokia agent. Every method fails with a
 * {@code BrokerException} when management cannot answer; the failure names the remedy.
 */
final class ActiveMqAdmin implements QueueAdmin {

    /** Operations in one POST. */
    static final int PER_POST = JolokiaClient.OPERATIONS_PER_PERMIT;

    private static final String GONE = "The broker no longer holds the message, or refused the action on it.";

    private final Cluster cluster;

    ActiveMqAdmin(Cluster cluster) {
        this.cluster = cluster;
    }

    @Override
    public Assessment management() {
        return ActiveMqAccess.managementRead(cluster);
    }

    @Override
    public long queueSize(ResourceId queue, Scope scope) {
        return ListRows.num(attributes(queue, scope, "QueueSize"), "QueueSize");
    }

    @Override
    public Depth depth(ResourceId queue, Scope scope) {
        return new Depth(queueSize(queue, scope), browseWindow(queue, scope));
    }

    /**
     * The broker's browse page size for the queue. It is read on its own: a broker that lacks the attribute (ActiveMQ
     * 5.18) refuses a read that names it, and that must cost only this fact, never the size.
     */
    private OptionalLong browseWindow(ResourceId queue, Scope scope) {
        JsonNode window;
        try {
            window = attributes(queue, scope, "MaxBrowsePageSize").get("MaxBrowsePageSize");
        } catch (BrokerException e) {
            return OptionalLong.empty();
        }
        return window != null && window.isNumber() && window.asLong() > 0
                ? OptionalLong.of(window.asLong())
                : OptionalLong.empty();
    }

    @Override
    public boolean isDeadLetterQueue(ResourceId queue, Scope scope) {
        return DeadLetters.is(queue.name(), ListRows.flag(attributes(queue, scope, "DLQ"), "DLQ"));
    }

    @Override
    public BulkOutcome actOnIds(ResourceId queue, Scope scope, List<MessageRef> refs, MessageAction action) {
        String operation = byId(action);
        String target = target(action);
        Session s = session(queue, scope);
        requireRetryable(s, queue, action);
        long done = 0;
        List<MessageRef> notDone = new ArrayList<>();
        Set<String> reasons = new LinkedHashSet<>();
        boolean failed = false;
        for (int from = 0; from < refs.size(); from += PER_POST) {
            List<MessageRef> chunk = refs.subList(from, Math.min(refs.size(), from + PER_POST));
            List<JolokiaResponse> answers;
            try {
                answers = s.jolokia.batch(chunk.stream()
                        .map(r -> target == null
                                ? JolokiaRequest.exec(s.mbean, operation, r.position())
                                : JolokiaRequest.exec(s.mbean, operation, r.position(), target))
                        .toList());
            } catch (BrokerException e) {
                if (done == 0 && notDone.isEmpty()) {
                    throw e;
                }
                notDone.addAll(refs.subList(from, refs.size()));
                reasons.add(e.getMessage());
                failed = true;
                break;
            }
            for (int i = 0; i < chunk.size(); i++) {
                JolokiaResponse answer = i < answers.size() ? answers.get(i) : null;
                if (answer != null && answer.status() == 403) {
                    throw JolokiaErrors.refusal(s.jolokia.node(), answer, operation);
                }
                if (answer != null
                        && answer.ok()
                        && answer.value() != null
                        && answer.value().asBoolean(false)) {
                    done++;
                } else {
                    notDone.add(chunk.get(i));
                    failed |= answer == null || !answer.ok();
                    reasons.add(answer == null || answer.ok() ? GONE : answer.failure());
                }
            }
        }
        // The broker sends a message to the target and then removes it, without a transaction: when it answers, the
        // message
        // has left, and a call that failed can have stopped between the two.
        return BulkOutcome.accounted(
                done, notDone, String.join("; ", reasons), failed || action instanceof MessageAction.Copy);
    }

    @Override
    public BulkOutcome actOnMatching(ResourceId queue, Scope scope, Optional<String> selector, MessageAction action) {
        String target = target(action);
        Session s = session(queue, scope);
        requireRetryable(s, queue, action);
        String operation;
        List<Object> arguments = new ArrayList<>();
        switch (action) {
            case MessageAction.Move m -> {
                operation = "moveMatchingMessagesTo(java.lang.String,java.lang.String)";
                arguments.add(selector.orElse(""));
                arguments.add(target);
            }
            case MessageAction.Copy c -> {
                operation = "copyMatchingMessagesTo(java.lang.String,java.lang.String)";
                arguments.add(selector.orElse(""));
                arguments.add(target);
            }
            case MessageAction.Delete d -> {
                operation = "removeMatchingMessages(java.lang.String)";
                arguments.add(selector.orElse(""));
            }
            case MessageAction.Retry r -> {
                if (selector.isPresent()) {
                    throw Unimplemented.of("retry only the messages that match a selector: the broker retries a whole"
                            + " dead-letter queue");
                }
                operation = "retryMessages()";
            }
            case MessageAction.DeadLetter d -> throw Unimplemented.of("dead-letter messages by hand");
        }
        JolokiaResponse answer = ActiveMqOperations.call(
                s.jolokia, JolokiaRequest.exec(s.mbean, operation, arguments.toArray()), operation);
        // The broker answers after it removed the last message it moved. A copy stays where it is.
        return BulkOutcome.accounted(
                ActiveMqOperations.count(answer), List.of(), "", action instanceof MessageAction.Copy);
    }

    private static String byId(MessageAction action) {
        return switch (action) {
            case MessageAction.Move m -> "moveMessageTo(java.lang.String,java.lang.String)";
            case MessageAction.Copy c -> "copyMessageTo(java.lang.String,java.lang.String)";
            case MessageAction.Delete d -> "removeMessage(java.lang.String)";
            case MessageAction.Retry r -> "retryMessage(java.lang.String)";
            case MessageAction.DeadLetter d -> throw Unimplemented.of("dead-letter messages by hand");
        };
    }

    /** The destination name an action moves or copies to, checked before the broker reads it as an address. */
    private static @Nullable String target(MessageAction action) {
        return switch (action) {
            case MessageAction.Move m -> Names.requireSimple("queue", m.target().name());
            case MessageAction.Copy c -> Names.requireSimple("queue", c.target().name());
            default -> null;
        };
    }

    private void requireRetryable(Session s, ResourceId queue, MessageAction action) {
        if (action instanceof MessageAction.Retry && !isDeadLetter(s, queue)) {
            throw new BrokerException(
                    Status.FAILED_PRECONDITION,
                    ErrorInfo.of(ErrorReasons.PRECONDITION_FAILED),
                    Dispatch.NOT_SENT,
                    s.jolokia.node(),
                    "Queue " + queue.name() + " is not a dead-letter queue, and the broker retries only messages"
                            + " held in one.");
        }
    }

    private boolean isDeadLetter(Session s, ResourceId queue) {
        JolokiaResponse read = s.jolokia.single(JolokiaRequest.read(s.mbean, "DLQ"));
        if (!read.ok()) {
            throw JolokiaErrors.refusal(s.jolokia.node(), read, "read DLQ");
        }
        return DeadLetters.is(queue.name(), ListRows.flag(read.value(), "DLQ"));
    }

    private JsonNode attributes(ResourceId queue, Scope scope, String... attributes) {
        Session s = session(queue, scope);
        JolokiaResponse read = s.jolokia.single(JolokiaRequest.read(s.mbean, attributes));
        if (!read.ok()) {
            throw JolokiaErrors.refusal(s.jolokia.node(), read, "read " + String.join(", ", attributes));
        }
        return read.value();
    }

    /** The live node's agent and the queue's MBean. */
    private record Session(NodeJolokia jolokia, String mbean) {}

    /** The live node of the one broker {@code scope} names; a network of brokers needs the scope to name one. */
    private Session session(ResourceId queue, Scope scope) {
        if (queue.path().segments().size() != 1) {
            throw Refusals.invalid("A queue is named by one segment: " + queue + ".");
        }
        List<NodeHandle> nodes = cluster.context().nodes(scope);
        if (cluster.context().groups(nodes).size() > 1) {
            throw Refusals.invalid("This cluster is a network of "
                    + cluster.context().groups().size() + " brokers; scope message actions to one node.");
        }
        Deadline deadline = Deadlines.current(cluster.options());
        Cluster.Management management = cluster.management(deadline, nodes);
        NodeJolokia jolokia = new NodeJolokia(management.client(), () -> deadline);
        String mbean = Destinations.queue(jolokia, Names.requireSimple("queue", queue.name()))
                .orElseThrow(() -> Destinations.gone(jolokia.node(), "queue", queue.name()));
        return new Session(jolokia, mbean);
    }
}
