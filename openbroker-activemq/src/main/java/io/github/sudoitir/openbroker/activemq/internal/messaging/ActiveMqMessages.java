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
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.concurrent.locks.ReentrantLock;
import org.apache.activemq.ActiveMQConnection;
import org.jspecify.annotations.Nullable;

/**
 * Browse, count, send and message actions. OpenWire carries the messages; {@link QueueAdmin} answers what only
 * management knows (a queue's size, the actions on messages by id), so browse, count by filter and send work with no
 * management endpoint at all, and say so where a total needs it.
 *
 * <p>A browse reads a queue from its head through a queue browser and ends where the broker ends it; see {@link
 * BrowseWindow}. The nodes of a connection are one shared-store group, so every call reads the serving node.
 */
public final class ActiveMqMessages implements Messages, AutoCloseable {

    /** The most matching messages one call scans past its page, to count them. */
    static final int SCAN_CAP = 10_000;

    private final ClusterContext cluster;
    private final QueueAdmin admin;
    private final Links links;
    private final ReentrantLock lock = new ReentrantLock();
    private @Nullable ActiveMQConnection shared;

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

    private <T> T call(String operation, ResourceId target, Work<T> work) {
        cluster.nodes();
        Permit permit = null;
        ActiveMQConnection connection = null;
        NodeId node = null;
        try {
            Serving.Dialed dialed = connection();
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

    /** The shared connection, dialled on first use and again after one broke. */
    private Serving.Dialed connection() {
        lock.lock();
        try {
            ActiveMQConnection current = shared;
            if (current != null && !current.isClosed() && !current.isTransportFailed()) {
                return new Serving.Dialed(
                        current,
                        cluster.nodes().stream()
                                .filter(n ->
                                        n.id().equals(cluster.serving().last().orElse(null)))
                                .findFirst()
                                .orElse(cluster.nodes().getFirst()));
            }
            if (current != null) {
                OpenWireSession.closeQuietly(current);
            }
            Serving.Dialed dialed = Serving.dial(links, 0, Optional.of("connect"), Optional.empty());
            shared = dialed.connection();
            return dialed;
        } finally {
            lock.unlock();
        }
    }

    private void forget(@Nullable ActiveMQConnection broken) {
        lock.lock();
        try {
            if (broken != null && shared == broken) {
                shared = null;
                OpenWireSession.closeQuietly(broken);
            }
        } finally {
            lock.unlock();
        }
    }

    /** The node that answers calls: the one that served last, or the first declared. */
    private List<NodeId> served() {
        return List.of(
                cluster.serving().last().orElse(cluster.nodes().getFirst().id()));
    }

    // ---- browse -------------------------------------------------------------

    @Override
    public BrowsePage browse(ResourceId subscription, Scope scope, BrowseRequest request) {
        Targets.requireQueue(subscription);
        cluster.nodes(scope);
        Queue queue = DestinationNames.queue(subscription);
        String selector = Selectors.of(request.filter());
        long skip =
                switch (request.position()) {
                    case Position.Earliest e -> 0L;
                    case Position.After a -> BrowseWindow.skip(a.cursor());
                    case Position.Latest l -> Long.MAX_VALUE;
                    case Position.AtOffsets o -> offset(o);
                    default -> throw Unimplemented.of("browse a queue from " + request.position());
                };
        long maxBody = Math.min(request.maxBodyBytes(), cluster.options().maxResponseBytes());
        Scanned scanned = call("browse", subscription, (session, node) -> {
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
        Sized sized = size(subscription);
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
                () -> unfilteredWindow(subscription, queue)));
        return new BrowsePage(scanned.page(), report.next(), report.total(), report.bound());
    }

    /** The offset of the node that answers: how many messages of the queue's browse order to pass over. */
    private long offset(Position.AtOffsets position) {
        Long offset = position.offsets().get(Shard.node(served().getFirst()));
        if (offset == null || offset < 0) {
            throw Refusals.invalid("A browse from offsets needs a non-negative offset for the node that answers, "
                    + served().getFirst() + ".");
        }
        return offset;
    }

    private record Scanned(
            List<io.github.sudoitir.openbroker.messaging.Message> page, long skipped, long beyond, boolean exhausted) {}

    /** A queue's size from management, or why there is none. */
    private record Sized(OptionalLong size, OptionalLong window, String failure) {}

    private Sized size(ResourceId queue) {
        try {
            QueueAdmin.Depth depth = admin.depth(queue);
            return new Sized(OptionalLong.of(depth.size()), depth.browseWindow(), "");
        } catch (BrokerException e) {
            return new Sized(OptionalLong.empty(), OptionalLong.empty(), String.valueOf(e.getMessage()));
        }
    }

    /** How many messages an unfiltered browse reaches: the window, which only a selector can hide the size of. */
    private long unfilteredWindow(ResourceId subscription, Queue queue) {
        return call("browse", subscription, (session, node) -> {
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
        cluster.nodes(scope);
        String selector = Selectors.of(filter);
        Sized sized = size(subscription);
        if (selector.isEmpty()) {
            Count count = sized.size().isPresent()
                    ? Count.exact(sized.size().getAsLong())
                    : Count.unavailable("The queue's size could not be read: " + sized.failure());
            return Partial.complete(new Total(Denominator.ALL, count), served());
        }
        Queue queue = DestinationNames.queue(subscription);
        long matches = call("count", subscription, (session, node) -> {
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
                () -> unfilteredWindow(subscription, queue)));
        return Partial.complete(report.total(), served());
    }

    @Override
    public Partial<Map<String, Long>> countBy(ResourceId subscription, Scope scope, MessageField field) {
        Targets.requireQueue(subscription);
        cluster.nodes(scope);
        Queue queue = DestinationNames.queue(subscription);
        long size = admin.queueSize(subscription);
        Map<String, Long> groups = new LinkedHashMap<>();
        long[] window = new long[1];
        call("count", subscription, (session, node) -> {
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
        return Partial.complete(groups, served());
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
        cluster.nodes(scope);
        Targets.Resolved resolved = Targets.resolve(target);
        long ceiling = cluster.options().maxResponseBytes();
        return call("send", resolved.resource(), (session, node) -> {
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
        cluster.nodes(scope);
        DestinationNames.queue(subscription);
        switch (action) {
            case MessageAction.Move m -> Targets.requireQueue(m.target());
            case MessageAction.Copy c -> Targets.requireQueue(c.target());
            case MessageAction.DeadLetter d ->
                throw Unimplemented.of("send a message to its dead-letter destination on request");
            case MessageAction.Delete d -> {}
            case MessageAction.Retry r -> requireDeadLetterQueue(subscription);
        }
        if (action instanceof MessageAction.Move(ResourceId to)) {
            DestinationNames.queue(to);
        } else if (action instanceof MessageAction.Copy(ResourceId to)) {
            DestinationNames.queue(to);
        }
        BulkOutcome outcome =
                switch (selection) {
                    case Selection.ById byId -> admin.actOnIds(subscription, List.copyOf(byId.refs()), action);
                    case Selection.ByFilter f ->
                        admin.actOnMatching(
                                subscription,
                                Optional.of(Selectors.bounded(Selectors.of(f.filter()), f.producedAtOrBefore())),
                                action);
                    case Selection.All all ->
                        admin.actOnMatching(
                                subscription,
                                all.producedAtOrBefore().isEmpty()
                                        ? Optional.empty()
                                        : Optional.of(Selectors.bounded("", all.producedAtOrBefore())),
                                action);
                };
        return Partial.complete(outcome, served());
    }

    /** A retry sends a dead-lettered message back where it came from, which only a dead-letter queue holds. */
    private void requireDeadLetterQueue(ResourceId queue) {
        if (!admin.isDeadLetterQueue(queue)) {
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
            connection();
            return Assessment.available("The serving node accepted the account on its OpenWire endpoint.");
        } catch (BrokerException e) {
            return Assessment.unavailable(String.valueOf(e.getMessage()), Optional.empty());
        }
    }

    @Override
    public void close() {
        lock.lock();
        try {
            if (shared != null) {
                OpenWireSession.closeQuietly(shared);
                shared = null;
            }
        } finally {
            lock.unlock();
        }
        links.close();
    }
}
