package io.github.sudoitir.openbroker.activemq.internal.messaging;

import io.github.sudoitir.openbroker.BrokerException;
import io.github.sudoitir.openbroker.Dispatch;
import io.github.sudoitir.openbroker.ErrorInfo;
import io.github.sudoitir.openbroker.ErrorReasons;
import io.github.sudoitir.openbroker.NodeId;
import io.github.sudoitir.openbroker.Outcome;
import io.github.sudoitir.openbroker.Partial;
import io.github.sudoitir.openbroker.Permit;
import io.github.sudoitir.openbroker.Status;
import io.github.sudoitir.openbroker.access.Assessment;
import io.github.sudoitir.openbroker.activemq.internal.ClusterContext;
import io.github.sudoitir.openbroker.activemq.internal.NodeHandle;
import io.github.sudoitir.openbroker.activemq.internal.QueueAdmin;
import io.github.sudoitir.openbroker.activemq.internal.Refusals;
import io.github.sudoitir.openbroker.activemq.internal.Selectors;
import io.github.sudoitir.openbroker.activemq.internal.Unimplemented;
import io.github.sudoitir.openbroker.activemq.internal.openwire.DestinationNames;
import io.github.sudoitir.openbroker.activemq.internal.openwire.LinkErrors;
import io.github.sudoitir.openbroker.activemq.internal.openwire.MessageCodec;
import io.github.sudoitir.openbroker.messaging.BrowsePage;
import io.github.sudoitir.openbroker.messaging.BrowseRequest;
import io.github.sudoitir.openbroker.messaging.BulkOutcome;
import io.github.sudoitir.openbroker.messaging.Count;
import io.github.sudoitir.openbroker.messaging.Denominator;
import io.github.sudoitir.openbroker.messaging.MessageAction;
import io.github.sudoitir.openbroker.messaging.MessageField;
import io.github.sudoitir.openbroker.messaging.MessageFilter;
import io.github.sudoitir.openbroker.messaging.MessageRef;
import io.github.sudoitir.openbroker.messaging.Messages;
import io.github.sudoitir.openbroker.messaging.OutboundMessage;
import io.github.sudoitir.openbroker.messaging.Position;
import io.github.sudoitir.openbroker.messaging.PropertyValue;
import io.github.sudoitir.openbroker.messaging.Selection;
import io.github.sudoitir.openbroker.messaging.SendReceipt;
import io.github.sudoitir.openbroker.messaging.SendTarget;
import io.github.sudoitir.openbroker.messaging.Total;
import io.github.sudoitir.openbroker.model.ResourceId;
import io.github.sudoitir.openbroker.model.Scope;
import io.github.sudoitir.openbroker.model.Shard;
import jakarta.jms.JMSException;
import jakarta.jms.MessageProducer;
import jakarta.jms.Queue;
import jakarta.jms.QueueBrowser;
import jakarta.jms.Session;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Enumeration;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.locks.ReentrantLock;
import org.apache.activemq.ActiveMQConnection;
import org.jspecify.annotations.Nullable;

/**
 * Browse, count, send and message actions. OpenWire carries the messages; {@link QueueAdmin} answers what only
 * management knows (a queue's size, the actions on messages by id), so browse, count by filter and send work with no
 * management endpoint at all, and say so where a total needs it.
 *
 * <p>A browse reads a queue from its head through a queue browser and ends where the broker ends it; see {@link
 * BrowseWindow}. A store group is one broker, so a call reads the serving node of the group it is scoped to; the
 * connections of the groups are separate, and a call on the whole cluster of a network that reads one broker's queue
 * is refused.
 */
public final class ActiveMqMessages implements Messages, AutoCloseable {

    /** The most matching messages one call scans past its page, to count them. */
    static final int SCAN_CAP = 10_000;

    private static final String BROWSE_ONE_BROKER = "Browse reads one broker; scope it to one node instance.";
    private static final String COUNT_ONE_BROKER = "Count reads one broker; scope it to one node instance.";

    private final ClusterContext cluster;
    private final QueueAdmin admin;
    private final Links links;
    private final ReentrantLock lock = new ReentrantLock();
    private final Map<String, ActiveMQConnection> shared = new LinkedHashMap<>();

    public ActiveMqMessages(ClusterContext cluster, QueueAdmin admin) {
        this.cluster = cluster;
        this.admin = admin;
        this.links = new Links(cluster);
    }

    /** One call on the connection operator calls share, on a session of its own. */
    @FunctionalInterface
    private interface Work<T> {
        T run(Session session, NodeId node) throws JMSException, IOException;
    }

    private <T> T call(String operation, ResourceId target, Scope scope, Work<T> work) {
        Permit permit = null;
        ActiveMQConnection connection = null;
        NodeId node = null;
        try {
            Serving.Dialed dialed = connection(cluster.orderedGroups(scope));
            connection = dialed.connection();
            node = dialed.node().id();
            permit = links.admit(dialed.node(), operation, Optional.of(target));
            try (Session session = connection.createSession(false, Session.AUTO_ACKNOWLEDGE)) {
                T result = work.run(session, node);
                permit.complete(Outcome.succeeded(), Optional.empty());
                return result;
            }
        } catch (JMSException e) {
            forget(connection);
            BrokerException failure =
                    LinkErrors.failure(node == null ? cluster.nodes().getFirst().id() : node, e, Optional.of(target));
            complete(permit, failure);
            throw failure;
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        } catch (BrokerException e) {
            complete(permit, e);
            throw e;
        } finally {
            if (permit != null) {
                permit.close();
            }
        }
    }

    private static void complete(@Nullable Permit permit, BrokerException failure) {
        if (permit != null) {
            permit.complete(Outcome.failed(failure), Optional.empty());
        }
    }

    /**
     * The shared connection of the first group that can be reached, in the order given: dialled on first use and
     * again after one broke. Only a group that cannot be dialled makes the next one be tried.
     */
    private Serving.Dialed connection(List<ClusterContext.Group> groups) {
        BrokerException last = null;
        for (ClusterContext.Group group : groups) {
            try {
                return connection(group);
            } catch (BrokerException e) {
                if (e.status() != Status.UNAVAILABLE) {
                    throw e;
                }
                last = e;
            }
        }
        throw last != null ? last : Refusals.invalid("This connection declares no node.");
    }

    private Serving.Dialed connection(ClusterContext.Group group) {
        lock.lock();
        try {
            ActiveMQConnection current = shared.get(group.id());
            if (current != null && !current.isClosed() && !current.isTransportFailed()) {
                return new Serving.Dialed(current, served(group));
            }
            if (current != null) {
                shared.remove(group.id());
                OpenWireSession.closeQuietly(current);
            }
            Serving.Dialed dialed = Serving.dial(
                    links, cluster.serving().dialOrder(group.nodes()), 0, Optional.of("connect"), Optional.empty());
            shared.put(group.id(), dialed.connection());
            return dialed;
        } finally {
            lock.unlock();
        }
    }

    private void forget(@Nullable ActiveMQConnection broken) {
        lock.lock();
        try {
            if (broken != null && shared.values().removeIf(c -> c == broken)) {
                OpenWireSession.closeQuietly(broken);
            }
        } finally {
            lock.unlock();
        }
    }

    /** The node of {@code group} that answers calls: the one that served last, or the first declared. */
    private NodeHandle served(ClusterContext.Group group) {
        NodeId last = cluster.serving().last(group.id()).orElse(null);
        return group.nodes().stream()
                .filter(n -> n.id().equals(last))
                .findFirst()
                .orElse(group.nodes().getFirst());
    }

    /** The nodes that answer calls scoped to {@code scope}: one per group, the one that served last or the first. */
    private List<NodeId> served(Scope scope) {
        return cluster.orderedGroups(scope).stream().map(g -> served(g).id()).toList();
    }

    /**
     * The one store group {@code scope} names.
     *
     * @param refusal what to say when the scope names several brokers of a network
     */
    private ClusterContext.Group single(Scope scope, String refusal) {
        List<ClusterContext.Group> groups = cluster.orderedGroups(scope);
        if (groups.size() > 1) {
            throw Refusals.invalid(refusal);
        }
        return groups.getFirst();
    }

    // ---- browse -------------------------------------------------------------

    @Override
    public BrowsePage browse(ResourceId subscription, Scope scope, BrowseRequest request) {
        Targets.requireQueue(subscription);
        ClusterContext.Group group = single(scope, BROWSE_ONE_BROKER);
        Queue queue = DestinationNames.queue(subscription);
        String selector = Selectors.of(request.filter());
        long skip =
                switch (request.position()) {
                    case Position.Earliest e -> 0L;
                    case Position.After a -> BrowseWindow.skip(a.cursor());
                    case Position.Latest l -> Long.MAX_VALUE;
                    case Position.AtOffsets o -> offset(o, group);
                    default -> throw Unimplemented.of("browse a queue from " + request.position());
                };
        long maxBody = Math.min(request.maxBodyBytes(), cluster.options().maxResponseBytes());
        Scanned scanned = call("browse", subscription, scope, (session, node) -> {
            QueueBrowser browser = session.createBrowser(queue, selector.isEmpty() ? null : selector);
            try {
                Enumeration<?> rows = browser.getEnumeration();
                List<io.github.sudoitir.openbroker.messaging.Message> page = new ArrayList<>();
                long seen = 0;
                while (page.size() < request.limit() && rows.hasMoreElements()) {
                    jakarta.jms.Message next = (jakarta.jms.Message) rows.nextElement();
                    if (seen++ >= skip) {
                        page.add(MessageCodec.read(next, subscription, node, maxBody));
                    }
                }
                long beyond = 0;
                while (beyond < SCAN_CAP && rows.hasMoreElements()) {
                    rows.nextElement();
                    beyond++;
                }
                boolean exhausted = !rows.hasMoreElements();
                return new Scanned(page, Math.min(seen, skip), beyond, exhausted);
            } finally {
                closeQuietly(browser);
            }
        });
        Sized sized = size(subscription, scope);
        BrowseWindow.Report report = BrowseWindow.report(new BrowseWindow.Facts(
                subscription.name(),
                !selector.isEmpty(),
                scanned.skipped(),
                scanned.page().size(),
                scanned.beyond(),
                scanned.exhausted(),
                sized.size(),
                sized.failure(),
                sized.window(),
                () -> unfilteredWindow(subscription, queue, scope)));
        return new BrowsePage(scanned.page(), report.next(), report.total(), report.bound());
    }

    /** The offset of the node that answers: how many messages of the queue's browse order to pass over. */
    private long offset(Position.AtOffsets position, ClusterContext.Group group) {
        NodeId answering = served(group).id();
        Long offset = position.offsets().get(Shard.node(answering));
        if (offset == null || offset < 0) {
            throw Refusals.invalid(
                    "A browse from offsets needs a non-negative offset for the node that answers, " + answering + ".");
        }
        return offset;
    }

    private record Scanned(
            List<io.github.sudoitir.openbroker.messaging.Message> page, long skipped, long beyond, boolean exhausted) {}

    /** A queue's size from management, or why there is none. */
    private record Sized(OptionalLong size, OptionalLong window, String failure) {}

    private Sized size(ResourceId queue, Scope scope) {
        try {
            QueueAdmin.Depth depth = admin.depth(queue, scope);
            return new Sized(OptionalLong.of(depth.size()), depth.browseWindow(), "");
        } catch (BrokerException e) {
            return new Sized(OptionalLong.empty(), OptionalLong.empty(), String.valueOf(e.getMessage()));
        }
    }

    /** How many messages an unfiltered browse reaches: the window, which only a selector can hide the size of. */
    private long unfilteredWindow(ResourceId subscription, Queue queue, Scope scope) {
        return call("browse", subscription, scope, (session, node) -> {
            QueueBrowser browser = session.createBrowser(queue);
            try {
                Enumeration<?> rows = browser.getEnumeration();
                long n = 0;
                while (rows.hasMoreElements()) {
                    rows.nextElement();
                    n++;
                }
                return n;
            } finally {
                closeQuietly(browser);
            }
        });
    }

    private static void closeQuietly(QueueBrowser browser) {
        try {
            browser.close();
        } catch (JMSException e) {
            // a browser on a broken connection holds nothing
        }
    }

    // ---- counts -------------------------------------------------------------

    @Override
    public Partial<Total> count(ResourceId subscription, Scope scope, Optional<MessageFilter> filter) {
        Targets.requireQueue(subscription);
        single(scope, COUNT_ONE_BROKER);
        String selector = Selectors.of(filter);
        Sized sized = size(subscription, scope);
        if (selector.isEmpty()) {
            Count count = sized.size().isPresent()
                    ? Count.exact(sized.size().getAsLong())
                    : Count.unavailable("The queue's size could not be read: " + sized.failure());
            return Partial.complete(new Total(Denominator.ALL, count), served(scope));
        }
        Queue queue = DestinationNames.queue(subscription);
        long matches = call("count", subscription, scope, (session, node) -> {
            QueueBrowser browser = session.createBrowser(queue, selector);
            try {
                Enumeration<?> rows = browser.getEnumeration();
                long n = 0;
                while (rows.hasMoreElements()) {
                    rows.nextElement();
                    n++;
                }
                return n;
            } finally {
                closeQuietly(browser);
            }
        });
        BrowseWindow.Report report = BrowseWindow.report(new BrowseWindow.Facts(
                subscription.name(),
                true,
                0,
                matches,
                0,
                true,
                sized.size(),
                sized.failure(),
                sized.window(),
                () -> unfilteredWindow(subscription, queue, scope)));
        return Partial.complete(report.total(), served(scope));
    }

    @Override
    public Partial<Map<String, Long>> countBy(ResourceId subscription, Scope scope, MessageField field) {
        Targets.requireQueue(subscription);
        single(scope, COUNT_ONE_BROKER);
        Queue queue = DestinationNames.queue(subscription);
        long size = admin.queueSize(subscription, scope);
        Map<String, Long> groups = new LinkedHashMap<>();
        long[] window = new long[1];
        call("count", subscription, scope, (session, node) -> {
            QueueBrowser browser = session.createBrowser(queue);
            try {
                Enumeration<?> rows = browser.getEnumeration();
                while (rows.hasMoreElements()) {
                    jakarta.jms.Message next = (jakarta.jms.Message) rows.nextElement();
                    window[0]++;
                    io.github.sudoitir.openbroker.messaging.Message read =
                            MessageCodec.read(next, subscription, node, 0);
                    value(read, field).ifPresent(v -> groups.merge(v, 1L, Long::sum));
                }
                return null;
            } finally {
                closeQuietly(browser);
            }
        });
        if (window[0] < size) {
            throw Unimplemented.of("count the messages of a queue by a field when the queue is deeper than the broker's"
                    + " browse window (" + window[0] + " of " + size + " messages are browsable)");
        }
        return Partial.complete(groups, served(scope));
    }

    private static Optional<String> value(io.github.sudoitir.openbroker.messaging.Message message, MessageField field) {
        return switch (field.source()) {
            case PROPERTY ->
                Optional.ofNullable(message.properties().get(field.name())).map(PropertyValue::asText);
            case HEADER ->
                switch (field.name()) {
                    case "id" -> message.headers().id();
                    case "correlationId" -> message.headers().correlationId();
                    case "type" -> message.headers().type();
                    case "replyTo" -> message.headers().replyTo();
                    case "groupId" -> message.headers().groupId();
                    case "contentType" -> message.headers().contentType();
                    case "origin" -> message.headers().origin();
                    case "priority" ->
                        message.headers().priority().isPresent()
                                ? Optional.of(String.valueOf(
                                        message.headers().priority().getAsInt()))
                                : Optional.empty();
                    default ->
                        throw Refusals.invalid("ActiveMQ Classic cannot count by the header " + field.name() + ".");
                };
        };
    }

    // ---- send ---------------------------------------------------------------

    @Override
    public SendReceipt send(SendTarget target, Scope scope, OutboundMessage message) {
        Targets.Resolved resolved = Targets.resolve(target);
        long ceiling = cluster.options().maxResponseBytes();
        return call("send", resolved.resource(), scope, (session, node) -> {
            try (MessageProducer producer = session.createProducer(resolved.destination())) {
                MessageCodec.Outgoing out =
                        MessageCodec.write(session, message, cluster.options().clock(), ceiling);
                producer.send(out.message(), out.deliveryMode(), out.priority(), out.timeToLive());
                return new SendReceipt(
                        Optional.ofNullable(out.message().getJMSMessageID()),
                        Optional.empty(),
                        Optional.of(node),
                        false);
            }
        });
    }

    // ---- bulk ---------------------------------------------------------------

    @Override
    public Partial<BulkOutcome> bulk(ResourceId subscription, Scope scope, Selection selection, MessageAction action) {
        Targets.requireQueue(subscription);
        if (selection.maximum().isPresent()) {
            throw Unimplemented.of("keep an action on messages to a maximum number");
        }
        Scope acting = actionScope(scope, selection);
        DestinationNames.queue(subscription);
        switch (action) {
            case MessageAction.Move m -> Targets.requireQueue(m.target());
            case MessageAction.Copy c -> Targets.requireQueue(c.target());
            case MessageAction.DeadLetter d ->
                throw Unimplemented.of("send a message to its dead-letter destination on request");
            case MessageAction.Delete d -> {}
            case MessageAction.Retry r -> requireDeadLetterQueue(subscription, acting);
        }
        if (action instanceof MessageAction.Move(ResourceId to)) {
            DestinationNames.queue(to);
        } else if (action instanceof MessageAction.Copy(ResourceId to)) {
            DestinationNames.queue(to);
        }
        BulkOutcome outcome =
                switch (selection) {
                    case Selection.ById byId -> admin.actOnIds(subscription, acting, List.copyOf(byId.refs()), action);
                    case Selection.ByFilter f ->
                        admin.actOnMatching(
                                subscription,
                                acting,
                                Optional.of(Selectors.bounded(Selectors.of(f.filter()), f.producedAtOrBefore())),
                                action);
                    case Selection.All all ->
                        admin.actOnMatching(
                                subscription,
                                acting,
                                all.producedAtOrBefore().isEmpty()
                                        ? Optional.empty()
                                        : Optional.of(Selectors.bounded("", all.producedAtOrBefore())),
                                action);
                };
        return Partial.complete(outcome, served(acting));
    }

    /**
     * The scope a message action runs in: {@code scope} when it names one broker, otherwise the node that the
     * messages' own shards name, when they all belong to one broker.
     *
     * @throws BrokerException {@code INVALID_ARGUMENT}, request not sent, when the action would reach several brokers
     */
    private Scope actionScope(Scope scope, Selection selection) {
        if (cluster.groups(cluster.nodes(scope)).size() <= 1) {
            return scope;
        }
        if (selection instanceof Selection.ById byId) {
            Set<ClusterContext.Group> groups = new LinkedHashSet<>();
            NodeId first = null;
            for (MessageRef ref : byId.refs()) {
                if (ref.shard() instanceof Shard.NodeInstance instance) {
                    first = first == null ? instance.node() : first;
                    groups.add(cluster.groupOf(instance.node()));
                }
            }
            if (groups.size() == 1) {
                return Scope.node(first);
            }
        }
        throw Refusals.invalid("This cluster is a network of "
                + cluster.groups().size() + " brokers; scope message actions to one node.");
    }

    /** A retry sends a dead-lettered message back where it came from, which only a dead-letter queue holds. */
    private void requireDeadLetterQueue(ResourceId queue, Scope scope) {
        if (!admin.isDeadLetterQueue(queue, scope)) {
            throw new BrokerException(
                    Status.FAILED_PRECONDITION,
                    ErrorInfo.of(ErrorReasons.PRECONDITION_FAILED),
                    Dispatch.NOT_SENT,
                    null,
                    "Only a dead-letter queue has messages to retry, and " + queue.name() + " is not one.");
        }
    }

    /**
     * Whether the data endpoint takes the account: judged from a connection alone, with no management. Which
     * destinations the account may use is known only when it uses them.
     */
    public Assessment assessData() {
        try {
            connection(cluster.orderedGroups(Scope.whole()));
            return Assessment.available("The serving node accepted the account on its OpenWire endpoint.");
        } catch (BrokerException e) {
            return Assessment.unavailable(String.valueOf(e.getMessage()), Optional.empty());
        }
    }

    @Override
    public void close() {
        lock.lock();
        try {
            shared.values().forEach(OpenWireSession::closeQuietly);
            shared.clear();
        } finally {
            lock.unlock();
        }
        links.close();
    }
}
