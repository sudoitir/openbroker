package io.github.sudoitir.openbroker.artemis.internal;

import io.github.sudoitir.openbroker.BrokerException;
import io.github.sudoitir.openbroker.Credentials.UsernamePassword;
import io.github.sudoitir.openbroker.Deadline;
import io.github.sudoitir.openbroker.Dispatch;
import io.github.sudoitir.openbroker.ErrorInfo;
import io.github.sudoitir.openbroker.ErrorReasons;
import io.github.sudoitir.openbroker.NodeId;
import io.github.sudoitir.openbroker.Partial;
import io.github.sudoitir.openbroker.Plane;
import io.github.sudoitir.openbroker.Status;
import io.github.sudoitir.openbroker.artemis.ArtemisKinds;
import io.github.sudoitir.openbroker.artemis.ArtemisMBeans;
import io.github.sudoitir.openbroker.artemis.JolokiaRequest;
import io.github.sudoitir.openbroker.artemis.JolokiaResponse;
import io.github.sudoitir.openbroker.messaging.BrowsePage;
import io.github.sudoitir.openbroker.messaging.BrowseRequest;
import io.github.sudoitir.openbroker.messaging.BulkEnd;
import io.github.sudoitir.openbroker.messaging.BulkNotice;
import io.github.sudoitir.openbroker.messaging.BulkOutcome;
import io.github.sudoitir.openbroker.messaging.BulkPreview;
import io.github.sudoitir.openbroker.messaging.Count;
import io.github.sudoitir.openbroker.messaging.Cursor;
import io.github.sudoitir.openbroker.messaging.Denominator;
import io.github.sudoitir.openbroker.messaging.Guarantee;
import io.github.sudoitir.openbroker.messaging.Message;
import io.github.sudoitir.openbroker.messaging.MessageAction;
import io.github.sudoitir.openbroker.messaging.MessageField;
import io.github.sudoitir.openbroker.messaging.MessageFilter;
import io.github.sudoitir.openbroker.messaging.MessageHeaders;
import io.github.sudoitir.openbroker.messaging.MessageRef;
import io.github.sudoitir.openbroker.messaging.Messages;
import io.github.sudoitir.openbroker.messaging.OutboundMessage;
import io.github.sudoitir.openbroker.messaging.Position;
import io.github.sudoitir.openbroker.messaging.Selection;
import io.github.sudoitir.openbroker.messaging.SendReceipt;
import io.github.sudoitir.openbroker.messaging.SendTarget;
import io.github.sudoitir.openbroker.messaging.Total;
import io.github.sudoitir.openbroker.model.ResourceId;
import io.github.sudoitir.openbroker.model.Scope;
import io.github.sudoitir.openbroker.model.Shard;
import io.github.sudoitir.openbroker.support.Deadlines;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.function.LongFunction;
import java.util.function.Supplier;
import javax.management.MalformedObjectNameException;
import javax.management.ObjectName;
import org.apache.activemq.artemis.api.core.ActiveMQException;
import org.apache.activemq.artemis.api.core.SimpleString;
import org.apache.activemq.artemis.api.core.client.ClientConsumer;
import org.apache.activemq.artemis.api.core.client.ClientMessage;
import org.apache.activemq.artemis.api.core.client.ClientProducer;
import org.jspecify.annotations.Nullable;
import tools.jackson.databind.JsonNode;

/**
 * Messages over each node's Jolokia agent. A queue exists per node, so browse reads one node and
 * every other call runs on each node of its scope. Each mutating call is one operation the broker
 * counts itself; by id, the ids go in batches of {@value #BY_ID_BATCH}, and a run that stops part-way
 * reports which ids it did not act on.
 */
public final class ArtemisMessages implements Messages {

    /** The broker returns at most this many rows per browse page. */
    static final int PAGE_CAP = 200;

    /** Ids acted on per batch request, charged one permit. */
    static final int BY_ID_BATCH = 50;

    /** The most messages that an action lists to act on them one by one. */
    private static final int LISTED = 20_000;

    private static final String CURSOR_PREFIX = "artemis.page:";

    /** How long a browse waits for the first message of a page. */
    private static final Duration FIRST_WAIT = Duration.ofSeconds(1);

    private static final String MESSAGE_COUNT = "MessageCount";

    /** Artemis message types: the broker writes text for 3 and base64-decodes the body for 4. */
    private static final int TEXT = 3;

    private static final int BYTES = 4;

    /**
     * The overload with {@code createMessageId} (2.33 and later): without it a message sent over
     * Jolokia carries no message id, unlike one sent over Core.
     */
    private static final String SEND =
            "sendMessage(java.util.Map,int,java.lang.String,boolean,java.lang.String,java.lang.String,boolean)";

    private final Cluster cluster;
    private final CoreLinks core;

    ArtemisMessages(Cluster cluster, CoreLinks core) {
        this.cluster = cluster;
        this.core = core;
    }

    // ---- browse -------------------------------------------------------------

    @Override
    public BrowsePage browse(ResourceId subscription, Scope scope, BrowseRequest request) {
        requireQueue(subscription);
        NodeHandle node = oneNode(scope, "Browse reads one node; scope it to one node instance.");
        Deadline deadline = Deadlines.current(cluster.options());
        String selector = Selectors.of(request.filter());
        int size = Math.min(request.limit(), PAGE_CAP);
        int page =
                switch (request.position()) {
                    case Position.Earliest e -> 1;
                    case Position.After a -> page(a.cursor());
                    case Position.Latest l -> 0;
                    case Position.AtOffsets o -> page(o, node, size);
                    default -> throw Unimplemented.of("browse an Artemis queue from " + request.position());
                };
        if (page > 0 && node.core().isPresent() && (long) page * size <= PAGE_CAP) {
            Optional<BrowsePage> overCore = browseOverCore(node, subscription, selector, page, size, request, deadline);
            if (overCore.isPresent()) {
                return overCore.get();
            }
        }
        return retryOnceIfGone(node, subscription, () -> {
            String mbean = cluster.queueMBean(node, subscription.name(), deadline);
            List<JolokiaResponse> responses = cluster.jolokia(node)
                    .batch(
                            List.of(
                                    JolokiaRequest.exec(
                                            mbean,
                                            "browse(int,int,java.lang.String)",
                                            Math.max(page, 1),
                                            size,
                                            selector),
                                    JolokiaRequest.read(mbean, MESSAGE_COUNT),
                                    addressSettings(mbean)),
                            deadline,
                            Optional.of(subscription));
            JolokiaResponse browsed = responses.getFirst();
            requireOk(browsed, node, "browse");
            int sizeLimit = attributeSizeLimit(responses.size() > 2 ? responses.get(2) : null);
            List<Message> messages = new ArrayList<>();
            if (page > 0 && browsed.value() != null && browsed.value().isArray()) {
                for (JsonNode row : browsed.value()) {
                    messages.add(BrowseRows.parse(row, subscription, node.id(), sizeLimit, request.maxBodyBytes()));
                }
            }
            JsonNode count = responses.size() > 1 && responses.get(1).ok()
                    ? responses.get(1).attribute(MESSAGE_COUNT)
                    : null;
            // The count is the whole queue's, with or without a filter.
            Total total = new Total(
                    Denominator.ALL,
                    count != null && count.isNumber()
                            ? Count.exact(count.asLong())
                            : Count.unavailable("The broker did not return this queue's message count."));
            int rows = browsed.value() != null && browsed.value().isArray()
                    ? browsed.value().size()
                    : 0;
            boolean more = page > 0
                    && rows == size
                    && (!(total.count() instanceof Count.Exact exact) || (long) page * size < exact.value());
            return new BrowsePage(
                    messages, more ? Optional.of(new Cursor(CURSOR_PREFIX + (page + 1))) : Optional.empty(), total);
        });
    }

    /**
     * A page read over Core, which carries whole bodies and typed properties, or empty when Core
     * could not serve it and management should. A browser has no offset, so only the first window
     * of a queue is read this way. A browser also stops at the first message not yet on the client,
     * part-way through a paging queue, so a page shorter than the broker says is visible is read
     * again over management.
     */
    private Optional<BrowsePage> browseOverCore(
            NodeHandle node,
            ResourceId subscription,
            String selector,
            int page,
            int size,
            BrowseRequest request,
            Deadline deadline) {
        long skip = (long) (page - 1) * size;
        List<Message> rows;
        try {
            String destination = Destinations.of(cluster, node, subscription, deadline);
            rows = core.call(node, "browse", Optional.of(subscription), deadline, session -> {
                List<Message> out = new ArrayList<>(size);
                try (ClientConsumer browser = session.createConsumer(
                        SimpleString.of(destination), selector.isEmpty() ? null : SimpleString.of(selector), true)) {
                    long index = 0;
                    // The first message may take a moment to arrive; the rest are already buffered or close.
                    ClientMessage m = browser.receive(FIRST_WAIT.toMillis());
                    while (m != null && out.size() < size) {
                        if (index++ >= skip) {
                            out.add(read(m, subscription, node, request.maxBodyBytes()));
                        }
                        m = browser.receiveImmediate();
                    }
                }
                return out;
            });
        } catch (BrokerException e) {
            if (ErrorReasons.INVALID_FILTER.equals(e.reason())) {
                throw e;
            }
            return Optional.empty();
        }
        if (!selector.isEmpty()) {
            return filteredPage(node, subscription, selector, page, size, rows, deadline);
        }
        Optional<long[]> depth = node.jolokia().isPresent() ? visible(node, subscription, deadline) : Optional.empty();
        if (depth.isPresent() && rows.size() < Math.min(size, depth.get()[1] - skip)) {
            return Optional.empty();
        }
        Total total = new Total(
                Denominator.ALL,
                depth.isPresent()
                        ? Count.exact(depth.get()[0])
                        : Count.unavailable("The broker did not return this queue's message count."));
        boolean more = depth.isPresent() && rows.size() == size && skip + size < depth.get()[1];
        return Optional.of(new BrowsePage(
                rows, more ? Optional.of(new Cursor(CURSOR_PREFIX + (page + 1))) : Optional.empty(), total));
    }

    /**
     * The page of what matches a filter, or empty when it is short and the broker has one more match. The broker is asked
     * for that one and not for their number, which up to 2.44 it counts among the first messages of the queue only.
     */
    private Optional<BrowsePage> filteredPage(
            NodeHandle node,
            ResourceId subscription,
            String selector,
            int page,
            int size,
            List<Message> rows,
            Deadline deadline) {
        boolean another = false;
        if (node.jolokia().isPresent()) {
            try {
                another = new TargetCheck(cluster, node, deadline)
                        .matches(
                                cluster.queueMBean(node, subscription.name(), deadline),
                                subscription,
                                selector,
                                (long) (page - 1) * size + rows.size() + 1);
            } catch (BrokerException e) {
                // The page itself is good; without the answer there is no next one.
            }
        }
        if (another && rows.size() < size) {
            return Optional.empty();
        }
        return Optional.of(new BrowsePage(
                rows,
                another ? Optional.of(new Cursor(CURSOR_PREFIX + (page + 1))) : Optional.empty(),
                new Total(
                        Denominator.ALL, Count.unavailable("The broker did not return this queue's message count."))));
    }

    /**
     * The queue's message count and the part of it a browser can see (less what is delivering and
     * what is scheduled); empty when unreadable.
     */
    private Optional<long[]> visible(NodeHandle node, ResourceId subscription, Deadline deadline) {
        try {
            String mbean = cluster.queueMBean(node, subscription.name(), deadline);
            JolokiaResponse res = cluster.jolokia(node)
                    .single(
                            JolokiaRequest.read(mbean, MESSAGE_COUNT, "DeliveringCount", "ScheduledCount"),
                            deadline,
                            Optional.of(subscription));
            if (!res.ok() || res.value() == null) {
                return Optional.empty();
            }
            long count = res.value().path(MESSAGE_COUNT).asLong();
            return Optional.of(new long[] {
                count,
                count
                        - res.value().path("DeliveringCount").asLong()
                        - res.value().path("ScheduledCount").asLong()
            });
        } catch (BrokerException e) {
            return Optional.empty();
        }
    }

    private static Message read(ClientMessage m, ResourceId subscription, NodeHandle node, long maxBodyBytes)
            throws ActiveMQException {
        try {
            return CoreBodies.read(m, subscription, node.id(), maxBodyBytes, Optional.empty());
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /**
     * The page an offset starts: the broker browses by page, so the offset into the node's queue is a
     * multiple of the limit.
     */
    private static int page(Position.AtOffsets at, NodeHandle node, int size) {
        Long offset = at.offsets().get(Shard.node(node.id()));
        if (offset == null || offset < 0 || offset % size != 0) {
            throw Queries.invalid(
                    "Browse an Artemis queue from an offset of this node that is a multiple of the limit.");
        }
        long page = offset / size + 1;
        if (page > Integer.MAX_VALUE) {
            throw Queries.invalid("That offset is past any queue Artemis can browse.");
        }
        return (int) page;
    }

    private static int page(Cursor cursor) {
        if (!cursor.token().startsWith(CURSOR_PREFIX)) {
            throw Queries.invalid("Not an Artemis browse cursor.");
        }
        try {
            int page = Integer.parseInt(cursor.token().substring(CURSOR_PREFIX.length()));
            if (page < 1) {
                throw Queries.invalid("Not an Artemis browse cursor.");
            }
            return page;
        } catch (NumberFormatException e) {
            throw Queries.invalid("Not an Artemis browse cursor.");
        }
    }

    /** The queue's address settings, read on the broker MBean its object name names. */
    static JolokiaRequest addressSettings(String queueMbean) {
        try {
            return addressSettings(
                    queueMbean,
                    ObjectName.unquote(ObjectName.getInstance(queueMbean).getKeyProperty("address")));
        } catch (MalformedObjectNameException | RuntimeException e) {
            throw new IllegalStateException("Not a queue MBean: " + queueMbean, e);
        }
    }

    /** The settings of another address of the broker that holds the queue. */
    static JolokiaRequest addressSettings(String queueMbean, String address) {
        try {
            ObjectName queue = ObjectName.getInstance(queueMbean);
            String broker = queue.getDomain() + ":broker=" + queue.getKeyProperty("broker");
            return JolokiaRequest.exec(broker, "getAddressSettingsAsJSON(java.lang.String)", address);
        } catch (MalformedObjectNameException | RuntimeException e) {
            throw new IllegalStateException("Not a queue MBean: " + queueMbean, e);
        }
    }

    private int attributeSizeLimit(@Nullable JolokiaResponse settings) {
        if (settings == null || !settings.ok()) {
            return BrowseRows.DEFAULT_ATTRIBUTE_SIZE_LIMIT;
        }
        try {
            JsonNode limit = settings.valueParsed(cluster.mapper()).get("managementMessageAttributeSizeLimit");
            return limit != null && limit.isNumber() ? limit.asInt() : BrowseRows.DEFAULT_ATTRIBUTE_SIZE_LIMIT;
        } catch (RuntimeException e) {
            return BrowseRows.DEFAULT_ATTRIBUTE_SIZE_LIMIT;
        }
    }

    // ---- counts -------------------------------------------------------------

    @Override
    public Partial<Total> count(ResourceId subscription, Scope scope, Optional<MessageFilter> filter) {
        requireQueue(subscription);
        String selector = Selectors.of(filter);
        Deadline deadline = Deadlines.current(cluster.options());
        Partial<List<Count>> counts = Fanout.each(
                cluster.nodes(scope),
                cluster.options(),
                node -> List.of(retryOnceIfGone(node, subscription, () -> {
                    String mbean = cluster.queueMBean(node, subscription.name(), deadline);
                    if (!selector.isEmpty()) {
                        return new TargetCheck(cluster, node, deadline).count(mbean, subscription, selector);
                    }
                    JolokiaResponse res = cluster.jolokia(node)
                            .single(JolokiaRequest.read(mbean, MESSAGE_COUNT), deadline, Optional.of(subscription));
                    requireOk(res, node, "read the message count");
                    JsonNode v = res.attribute(MESSAGE_COUNT);
                    return Count.exact(v == null ? 0L : v.asLong());
                })));
        return counts.map(values -> new Total(
                selector.isEmpty() ? Denominator.ALL : Denominator.MATCHING,
                values.stream().reduce(Count.exact(0), ArtemisMessages::sum)));
    }

    @Override
    public Partial<Map<String, Long>> countBy(ResourceId subscription, Scope scope, MessageField field) {
        requireQueue(subscription);
        String property =
                switch (field.source()) {
                    case PROPERTY -> field.name();
                    case HEADER -> headerProperty(field.name());
                };
        Deadline deadline = Deadlines.current(cluster.options());
        Partial<List<Map<String, Long>>> groups = Fanout.each(
                cluster.nodes(scope),
                cluster.options(),
                node -> List.of(retryOnceIfGone(node, subscription, () -> {
                    String mbean = cluster.queueMBean(node, subscription.name(), deadline);
                    JolokiaResponse res = cluster.jolokia(node)
                            .single(
                                    JolokiaRequest.exec(
                                            mbean, "countMessages(java.lang.String,java.lang.String)", "", property),
                                    deadline,
                                    Optional.of(subscription));
                    requireOk(res, node, "countMessages");
                    Map<String, Long> out = new LinkedHashMap<>();
                    JsonNode grouped = res.valueParsed(cluster.mapper());
                    if (grouped != null && grouped.isObject()) {
                        grouped.properties()
                                .forEach(e -> out.put(e.getKey(), e.getValue().asLong()));
                    }
                    if (cutShort(new TargetCheck(cluster, node, deadline), subscription, mbean, out)) {
                        throw Unimplemented.of(
                                "count all messages of this queue by a field: up to 2.44 Artemis looks at the"
                                        + " first messages only");
                    }
                    return out;
                })));
        return groups.map(all -> {
            Map<String, Long> merged = new LinkedHashMap<>();
            all.forEach(m -> m.forEach((k, v) -> merged.merge(k, v, Long::sum)));
            return merged;
        });
    }

    /**
     * Whether the groups are of the first messages only. Up to 2.44 the broker stops at the number that a browse gives by
     * default, so groups of exactly that many messages are cut short when there is one more message. An account that may
     * not read that number is told so for any groups that are not of all messages.
     */
    private static boolean cutShort(
            TargetCheck targets, ResourceId subscription, String mbean, Map<String, Long> groups) {
        long looked = groups.values().stream().mapToLong(Long::longValue).sum();
        OptionalLong size = targets.pageSize(mbean, subscription);
        return (size.isEmpty() || looked == size.getAsLong()) && targets.matches(mbean, subscription, "", looked + 1);
    }

    private static String headerProperty(String header) {
        return switch (header) {
            case "correlationId" -> BrowseRows.CORRELATION_ID;
            case "type" -> BrowseRows.TYPE;
            case "replyTo" -> BrowseRows.REPLY_TO;
            case "groupId" -> BrowseRows.GROUP_ID;
            case "deduplicationId" -> BrowseRows.DUPLICATE_ID;
            case "origin" -> BrowseRows.ORIGIN;
            default -> throw Queries.invalid("Artemis cannot count by the header " + header + ".");
        };
    }

    // ---- send ---------------------------------------------------------------

    @Override
    public SendReceipt send(SendTarget target, Scope scope, OutboundMessage message) {
        Deadline deadline = Deadlines.current(cluster.options());
        BrokerException last = null;
        for (NodeHandle node : cluster.nodes(scope)) {
            try {
                return node.core().isPresent()
                        ? sendOverCoreOrManagement(node, target, message, deadline)
                        : sendOverJolokia(node, target, message, deadline);
            } catch (BrokerException e) {
                if (!ErrorReasons.RESOURCE_GONE.equals(e.reason())) {
                    throw e;
                }
                last = e;
            }
        }
        throw last != null ? last : Queries.invalid("The scope names no node.");
    }

    /**
     * Over Core, or over management when Core could not be reached and the message never left: a node
     * whose Core endpoint is not reachable from here still takes the send, as text properties.
     */
    private SendReceipt sendOverCoreOrManagement(
            NodeHandle node, SendTarget target, OutboundMessage message, Deadline deadline) {
        try {
            return sendOverCore(node, target, message, deadline);
        } catch (BrokerException e) {
            if (e.dispatch() != Dispatch.NOT_SENT
                    || !ErrorReasons.UNREACHABLE.equals(e.reason())
                    || node.jolokia().isEmpty()) {
                throw e;
            }
            return sendOverJolokia(node, target, message, deadline);
        }
    }

    /** Over Core: the message as it was given, typed properties and all. */
    private SendReceipt sendOverCore(NodeHandle node, SendTarget target, OutboundMessage message, Deadline deadline) {
        ResourceId resource;
        String destination;
        switch (target) {
            case SendTarget.ToSubscription s -> {
                requireQueue(s.subscription());
                resource = s.subscription();
                destination = Destinations.of(cluster, node, resource, deadline);
            }
            case SendTarget.ToDestination d -> {
                requireAddress(d);
                resource = d.destination();
                destination = resource.name();
            }
        }
        String id = core.call(node, "send", Optional.of(resource), deadline, session -> {
            try (CoreBodies.Built built =
                            CoreBodies.write(session, message, cluster.options().clock(), Optional.empty());
                    ClientProducer producer = session.createProducer()) {
                producer.send(SimpleString.of(destination), built.message());
                Object userId = built.message().getUserID();
                return userId == null ? null : "ID:" + userId;
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        });
        return new SendReceipt(Optional.ofNullable(id), Optional.empty(), Optional.of(node.id()), false);
    }

    /**
     * Over management, for a node without a Core endpoint: {@code sendMessage} takes string
     * properties only, so a typed property arrives as its text.
     */
    private SendReceipt sendOverJolokia(
            NodeHandle node, SendTarget target, OutboundMessage message, Deadline deadline) {
        Map<String, Object> properties = sendProperties(message);
        byte[] body = message.body()
                .bytes()
                .map(b -> b.toByteArray())
                .orElseThrow(() -> Queries.invalid(
                        "A message sent over Jolokia carries its whole body in memory; stream large ones over Core."));
        String text = utf8(body);
        boolean asText = text != null
                && message.headers()
                        .contentType()
                        .map(t -> t.startsWith("text/") || t.contains("json") || t.contains("xml"))
                        .orElse(true);
        // The broker makes the sender the message's validated user, so the management account sends it.
        return sendOn(
                node,
                target,
                properties,
                asText ? TEXT : BYTES,
                asText ? text : Base64.getEncoder().encodeToString(body),
                message.headers().durable().orElse(true),
                Accounts.account(cluster.credentials().forPlane(Plane.MANAGEMENT)),
                deadline);
    }

    private SendReceipt sendOn(
            NodeHandle node,
            SendTarget target,
            Map<String, Object> properties,
            int type,
            String payload,
            boolean durable,
            Optional<UsernamePassword> account,
            Deadline deadline) {
        JolokiaClient client = cluster.jolokia(node);
        ResourceId resource;
        String mbean;
        switch (target) {
            case SendTarget.ToSubscription s -> {
                requireQueue(s.subscription());
                resource = s.subscription();
                mbean = cluster.queueMBean(node, resource.name(), deadline);
            }
            case SendTarget.ToDestination d -> {
                requireAddress(d);
                resource = d.destination();
                mbean = ArtemisMBeans.address(client.brokerName(deadline), resource.name());
            }
        }
        JolokiaResponse res = client.single(
                JolokiaRequest.exec(
                        mbean,
                        SEND,
                        properties,
                        type,
                        payload,
                        durable,
                        account.map(UsernamePassword::username).orElse(""),
                        account.map(a -> a.password().reveal()).orElse(""),
                        true),
                deadline,
                Optional.of(resource));
        if (!res.ok()) {
            if (res.errorType() != null && res.errorType().contains(Errors.MBEAN_ABSENT)) {
                cluster.forgetQueue(node, resource.name());
                throw gone(resource, node);
            }
            throw Errors.refusal(node.id(), res, "sendMessage");
        }
        JsonNode id = res.value();
        return new SendReceipt(
                id == null || id.isNull() || id.asString().isBlank() ? Optional.empty() : Optional.of(id.asString()),
                Optional.empty(),
                Optional.of(node.id()),
                false);
    }

    /**
     * The headers and properties as {@code sendMessage} takes them: strings, under the broker's own
     * names. The operation takes a {@code Map<String,String>}, so a typed property arrives as its text.
     * A header Jolokia cannot carry is refused rather than dropped.
     */
    static Map<String, Object> sendProperties(OutboundMessage message) {
        MessageHeaders h = message.headers();
        if (h.priority().isPresent() || h.expiresAt().isPresent() || h.key().isPresent() || h.id().isPresent()) {
            throw Queries.invalid(
                    "A message sent over Jolokia cannot set its id, priority, expiry or key; send it over Core.");
        }
        Map<String, Object> out = new HashMap<>();
        message.properties().forEach((name, value) -> out.put(JmsNames.stored(name), value.asText()));
        // Headers last: a header wins over a property of the same broker name.
        h.correlationId().ifPresent(v -> out.put(BrowseRows.CORRELATION_ID, v));
        h.type().ifPresent(v -> out.put(BrowseRows.TYPE, v));
        h.replyTo().ifPresent(v -> out.put(BrowseRows.REPLY_TO, v));
        h.groupId().ifPresent(v -> out.put(BrowseRows.GROUP_ID, v));
        h.deduplicationId().ifPresent(v -> out.put(BrowseRows.DUPLICATE_ID, v));
        h.deliverAt().ifPresent(v -> out.put(BrowseRows.SCHEDULED_DELIVERY, String.valueOf(v.toEpochMilli())));
        return out;
    }

    private static @Nullable String utf8(byte[] body) {
        try {
            return StandardCharsets.UTF_8
                    .newDecoder()
                    .onMalformedInput(CodingErrorAction.REPORT)
                    .onUnmappableCharacter(CodingErrorAction.REPORT)
                    .decode(ByteBuffer.wrap(body))
                    .toString();
        } catch (CharacterCodingException e) {
            return null;
        }
    }

    // ---- bulk ---------------------------------------------------------------

    @Override
    public Partial<BulkOutcome> bulk(ResourceId subscription, Scope scope, Selection selection, MessageAction action) {
        requireQueue(subscription);
        if (selection.maximum().isPresent()) {
            NodeHandle node = firstMoveNode(subscription, scope, action);
            Deadline within = Deadlines.current(cluster.options());
            return Fanout.each(
                            List.of(node),
                            cluster.options(),
                            n -> List.of(retryOnceIfGone(
                                    n,
                                    subscription,
                                    () -> firstMove(n, subscription, selection, action, within)
                                            .run())))
                    .map(done -> done.isEmpty() ? BulkOutcome.accounted(0, List.of(), "", false) : done.getFirst());
        }
        if (action instanceof MessageAction.Move(ResourceId to)) {
            requireQueue(to);
        }
        if (action instanceof MessageAction.Copy(ResourceId to)) {
            requireQueue(to);
        }
        Deadline deadline = Deadlines.current(cluster.options());
        Partial<List<BulkOutcome>> outcomes = Fanout.each(
                cluster.nodes(scope),
                cluster.options(),
                node -> List.of(retryOnceIfGone(node, subscription, () -> {
                    String mbean = cluster.queueMBean(node, subscription.name(), deadline);
                    TargetCheck targets = new TargetCheck(cluster, node, deadline);
                    return switch (selection) {
                        case Selection.ById byId -> {
                            List<Long> ids = ids(byId, node);
                            if (ids.isEmpty()) {
                                yield BulkOutcome.accounted(0, List.of(), "", staysInSource(action));
                            }
                            if (action instanceof MessageAction.Retry) {
                                yield new Retry(cluster, node, deadline, subscription, mbean)
                                        .chosen(ids, some -> byIds(node, subscription, mbean, some, action, deadline));
                            }
                            targets.require(action, subscription, mbean, "");
                            yield byIds(node, subscription, mbean, ids, action, deadline);
                        }
                        case Selection.ByFilter f -> {
                            String selector = Selectors.bounded(Selectors.of(f.filter()), f.producedAtOrBefore());
                            yield byFilter(targets, node, subscription, mbean, selector, action, deadline);
                        }
                        case Selection.All all -> {
                            String selector = Selectors.bounded("", all.producedAtOrBefore());
                            yield byFilter(targets, node, subscription, mbean, selector, action, deadline);
                        }
                    };
                })));
        return outcomes.map(ArtemisMessages::combine);
    }

    @Override
    public BulkPreview preview(ResourceId subscription, Scope scope, Selection selection, MessageAction action) {
        requireQueue(subscription);
        if (selection.maximum().isEmpty()) {
            if (action instanceof MessageAction.DeadLetter) {
                return previewDeadLettering(subscription, scope, selection);
            }
            throw Unimplemented.of("preview an action on messages that has no maximum, other than a dead-lettering");
        }
        NodeHandle node = firstMoveNode(subscription, scope, action);
        Deadline deadline = Deadlines.current(cluster.options());
        return retryOnceIfGone(
                node,
                subscription,
                () -> firstMove(node, subscription, selection, action, deadline).preview());
    }

    /** Both counts together, trusted no more than the lesser of them. */
    static Count sum(Count one, Count other) {
        if (one instanceof Count.Unavailable || other instanceof Count.Unavailable) {
            return one instanceof Count.Unavailable ? one : other;
        }
        long sum = value(one) + value(other);
        return one instanceof Count.Exact && other instanceof Count.Exact ? Count.exact(sum) : Count.estimate(sum);
    }

    private static long value(Count count) {
        return switch (count) {
            case Count.Exact(long value) -> value;
            case Count.Estimate(long value) -> value;
            case Count.Unavailable unavailable -> 0;
        };
    }

    private BulkPreview previewDeadLettering(ResourceId subscription, Scope scope, Selection selection) {
        Deadline deadline = Deadlines.current(cluster.options());
        Count messages = Count.exact(0);
        List<BulkNotice> notices = new ArrayList<>();
        for (NodeHandle node : cluster.nodes(scope)) {
            Count here = retryOnceIfGone(node, subscription, () -> {
                String mbean = cluster.queueMBean(node, subscription.name(), deadline);
                TargetCheck targets = new TargetCheck(cluster, node, deadline);
                String selector =
                        switch (selection) {
                            case Selection.ByFilter f ->
                                Selectors.bounded(Selectors.of(f.filter()), f.producedAtOrBefore());
                            case Selection.All all -> Selectors.bounded("", all.producedAtOrBefore());
                            case Selection.ById byId -> "";
                        };
                List<BulkNotice> found = targets.deadLetter(subscription, mbean, selector);
                Count count = selection instanceof Selection.ById byId
                        ? Count.estimate(ids(byId, node).size())
                        : targets.count(mbean, subscription, selector);
                found.stream().filter(notice -> !notices.contains(notice)).forEach(notices::add);
                return count;
            });
            messages = sum(messages, here);
        }
        return new BulkPreview(messages, Optional.empty(), Guarantee.TRANSACTED, FirstMove.PROMISE, notices);
    }

    /** The one node of a move with a maximum, or a refusal before any call to the broker. */
    private NodeHandle firstMoveNode(ResourceId source, Scope scope, MessageAction action) {
        if (!(action instanceof MessageAction.Move(ResourceId to))) {
            throw Unimplemented.of("keep any action on messages but a move to a maximum number");
        }
        requireQueue(to);
        if (to.name().equals(source.name())) {
            throw Queries.invalid("The target is the queue the messages are in.");
        }
        return oneNode(
                scope, "Each node has its own first messages; scope a move with a maximum to one node instance.");
    }

    private FirstMove firstMove(
            NodeHandle node, ResourceId source, Selection selection, MessageAction action, Deadline deadline) {
        String selector =
                switch (selection) {
                    case Selection.ByFilter f -> Selectors.bounded(Selectors.of(f.filter()), f.producedAtOrBefore());
                    case Selection.All all -> Selectors.bounded("", all.producedAtOrBefore());
                    case Selection.ById byId -> throw new IllegalStateException("Chosen messages have no maximum.");
                };
        return new FirstMove(
                cluster,
                node,
                source,
                ((MessageAction.Move) action).target(),
                selector,
                selection.maximum().getAsLong(),
                deadline);
    }

    /** The ids of the refs that are on this node, ascending: a selection is a set, so its own order says nothing. */
    private static List<Long> ids(Selection.ById byId, NodeHandle node) {
        List<Long> ids = new ArrayList<>();
        for (MessageRef ref : byId.refs()) {
            if (ref.shard() instanceof Shard.NodeInstance(NodeId at) && at.equals(node.id())) {
                try {
                    ids.add(Long.parseLong(ref.position()));
                } catch (NumberFormatException e) {
                    throw Queries.invalid("Not an Artemis message id: " + ref.position());
                }
            }
        }
        Collections.sort(ids);
        return ids;
    }

    private BulkOutcome byIds(
            NodeHandle node,
            ResourceId subscription,
            String mbean,
            List<Long> ids,
            MessageAction action,
            Deadline deadline) {
        if (ids.isEmpty()) {
            return BulkOutcome.accounted(0, List.of(), "", staysInSource(action));
        }
        LongFunction<JolokiaRequest> request =
                switch (action) {
                    case MessageAction.Move(ResourceId to) ->
                        id -> JolokiaRequest.exec(mbean, "moveMessage(long,java.lang.String)", id, to.name());
                    case MessageAction.Copy(ResourceId to) ->
                        id -> JolokiaRequest.exec(mbean, "copyMessage(long,java.lang.String)", id, to.name());
                    case MessageAction.Delete d -> id -> JolokiaRequest.exec(mbean, "removeMessage(long)", id);
                    case MessageAction.Retry r -> id -> JolokiaRequest.exec(mbean, "retryMessage(long)", id);
                    case MessageAction.DeadLetter d ->
                        id -> JolokiaRequest.exec(mbean, "sendMessageToDeadLetterAddress(long)", id);
                };
        return eachId(node, subscription, ids, request, action, deadline);
    }

    /** @param selector the messages it acts on, or empty for every message */
    private BulkOutcome byFilter(
            TargetCheck targets,
            NodeHandle node,
            ResourceId subscription,
            String mbean,
            String selector,
            MessageAction action,
            Deadline deadline) {
        if (!(action instanceof MessageAction.Retry)) {
            targets.require(action, subscription, mbean, selector);
        }
        return switch (action) {
            case MessageAction.Move(ResourceId to) ->
                moved(counted(
                        node,
                        subscription,
                        JolokiaRequest.exec(
                                mbean, "moveMessages(java.lang.String,java.lang.String)", selector, to.name()),
                        deadline));
            case MessageAction.Delete d ->
                moved(counted(
                        node,
                        subscription,
                        JolokiaRequest.exec(mbean, "removeMessages(java.lang.String)", selector),
                        deadline));
            case MessageAction.DeadLetter d ->
                moved(counted(
                        node,
                        subscription,
                        JolokiaRequest.exec(mbean, "sendMessagesToDeadLetterAddress(java.lang.String)", selector),
                        deadline));
            case MessageAction.Retry r ->
                new Retry(cluster, node, deadline, subscription, mbean)
                        .matching(
                                selector,
                                () -> counted(
                                        node, subscription, JolokiaRequest.exec(mbean, "retryMessages()"), deadline),
                                filter -> listed(targets, subscription, mbean, filter),
                                some -> byIds(node, subscription, mbean, some, action, deadline));
            // Artemis has no bulk copy: the matching ids are listed and acted on.
            case MessageAction.Copy c ->
                byIds(node, subscription, mbean, listed(targets, subscription, mbean, selector), action, deadline);
        };
    }

    /**
     * The broker takes a message off the queue and routes it in one transaction, so it is never in both places. The one
     * exception the driver cannot see is a queue that is non-destructive by its own configuration: it gives the
     * messages back when the broker restarts (ADR-0059).
     */
    private static BulkOutcome moved(long done) {
        return BulkOutcome.accounted(done, List.of(), "", false);
    }

    /** Whether the message is in both places afterwards: only a copy is, see {@link #moved}. */
    private static boolean staysInSource(MessageAction action) {
        return action instanceof MessageAction.Copy;
    }

    private long counted(NodeHandle node, ResourceId subscription, JolokiaRequest request, Deadline deadline) {
        JolokiaResponse res = cluster.jolokia(node).single(request, deadline, Optional.of(subscription));
        requireOk(res, node, request.operation());
        return res.value() == null ? 0L : res.value().asLong();
    }

    /** The messages that match, refused when they are too many to act on one by one. */
    private static TargetCheck.Listed listed(
            TargetCheck targets, ResourceId subscription, String mbean, String selector) {
        TargetCheck.Listed listed = targets.ids(mbean, subscription, selector, LISTED + 1);
        if (listed.ids().size() > LISTED) {
            targets.require(List.of(TargetCheck.refuses(
                    ErrorReasons.PRECONDITION_FAILED,
                    "More than " + LISTED + " messages match, and the broker needs them one by one. Nothing was done;"
                            + " choose fewer, with a filter or a time limit.")));
        }
        return listed;
    }

    private BulkOutcome byIds(
            NodeHandle node,
            ResourceId subscription,
            String mbean,
            TargetCheck.Listed listed,
            MessageAction action,
            Deadline deadline) {
        BulkOutcome done = byIds(node, subscription, mbean, listed.ids(), action, deadline);
        // One that the list missed is still there.
        return listed.whole() || !(done.left() instanceof Count.Exact(long left))
                ? done
                : new BulkOutcome(
                        done.done(),
                        done.notDone(),
                        done.notDoneReason(),
                        done.end(),
                        Count.estimate(left),
                        done.unknown(),
                        done.mayRepeat());
    }

    /**
     * Acts on the ids in batches and counts those the broker answers {@code true} for. An id it answers
     * {@code false} for is listed as not done with the reason for the action, and the run goes on. A
     * batch runs every operation in it even after one fails, so all its results count before the run
     * stops; later batches are not sent. Of a batch whose answer never came, nobody knows which ids were acted on:
     * they are counted as unknown and not listed. A failure is thrown when nothing was done or declined before it.
     */
    private BulkOutcome eachId(
            NodeHandle node,
            ResourceId subscription,
            List<Long> ids,
            LongFunction<JolokiaRequest> request,
            MessageAction action,
            Deadline deadline) {
        long done = 0;
        List<Long> declined = new ArrayList<>();
        for (int from = 0; from < ids.size(); from += BY_ID_BATCH) {
            List<Long> chunk = ids.subList(from, Math.min(ids.size(), from + BY_ID_BATCH));
            List<JolokiaResponse> responses;
            try {
                responses = cluster.jolokia(node)
                        .batch(chunk.stream().map(request::apply).toList(), deadline, Optional.of(subscription));
            } catch (BrokerException e) {
                if (done == 0 && declined.isEmpty()) {
                    throw e;
                }
                int unknown = e.dispatch() == Dispatch.IN_DOUBT ? chunk.size() : 0;
                List<Long> notDone = new ArrayList<>(declined);
                notDone.addAll(ids.subList(from + unknown, ids.size()));
                return stopped(node, subscription, done, declined, notDone, unknown, e, action);
            }
            List<Long> refused = new ArrayList<>();
            int unknown = 0;
            BrokerException first = null;
            for (int i = 0; i < chunk.size(); i++) {
                JolokiaResponse res = i < responses.size() ? responses.get(i) : null;
                if (res != null && res.ok()) {
                    if (res.value() != null && res.value().asBoolean()) {
                        done++;
                    } else {
                        declined.add(chunk.get(i));
                    }
                    continue;
                }
                if (res == null) {
                    unknown++;
                } else {
                    refused.add(chunk.get(i));
                }
                if (first == null) {
                    first = res == null
                            ? Errors.badResponse(node.id(), "The broker returned fewer results than operations.", null)
                            : Errors.refusal(node.id(), res, "message action");
                }
            }
            if (first != null) {
                if (done == 0 && declined.isEmpty()) {
                    throw first;
                }
                List<Long> notDone = new ArrayList<>(declined);
                notDone.addAll(refused);
                notDone.addAll(ids.subList(from + chunk.size(), ids.size()));
                return stopped(node, subscription, done, declined, notDone, unknown, first, action);
            }
        }
        if (declined.isEmpty()) {
            return BulkOutcome.accounted(done, List.of(), "", staysInSource(action));
        }
        return BulkOutcome.accounted(
                done,
                refs(subscription, node, declined),
                declinedReason(action, declined.size()),
                staysInSource(action));
    }

    private static BulkOutcome stopped(
            NodeHandle node,
            ResourceId subscription,
            long done,
            List<Long> declined,
            List<Long> notDone,
            int unknown,
            BrokerException failure,
            MessageAction action) {
        return new BulkOutcome(
                done,
                refs(subscription, node, notDone),
                reason(action, declined, failure),
                FirstMove.end(failure),
                unknown == 0 ? Count.exact(notDone.size()) : Count.estimate(notDone.size()),
                unknown,
                staysInSource(action));
    }

    /** The reasons a run stopped with some ids not done, joined: the declined ids' first, then the failure's. */
    private static String reason(MessageAction action, List<Long> declined, BrokerException failure) {
        return declined.isEmpty()
                ? failure.getMessage()
                : declinedReason(action, declined.size()) + "; " + failure.getMessage();
    }

    /** Why the broker may answer {@code false} for an id, by action. */
    private static String declinedReason(MessageAction action, int count) {
        String held = "it no longer holds them";
        return switch (action) {
            case MessageAction.Retry r ->
                "The broker did not retry " + count + " of the messages: " + held
                        + ", or they carry no original address to return to.";
            case MessageAction.Move m -> "The broker did not move " + count + " of the messages: " + held + ".";
            case MessageAction.Copy c -> "The broker did not copy " + count + " of the messages: " + held + ".";
            case MessageAction.Delete d -> "The broker did not delete " + count + " of the messages: " + held + ".";
            case MessageAction.DeadLetter d ->
                "The broker did not send " + count + " of the messages to the dead-letter address: " + held + ".";
        };
    }

    private static List<MessageRef> refs(ResourceId subscription, NodeHandle node, List<Long> ids) {
        return ids.stream()
                .map(id -> new MessageRef(subscription, Shard.node(node.id()), String.valueOf(id)))
                .toList();
    }

    private static BulkOutcome combine(List<BulkOutcome> outcomes) {
        long done = 0;
        List<MessageRef> notDone = new ArrayList<>();
        String reason = "";
        BulkEnd end = BulkEnd.COMPLETE;
        Count left = Count.exact(0);
        long unknown = 0;
        boolean mayRepeat = false;
        for (BulkOutcome o : outcomes) {
            mayRepeat |= o.mayRepeat();
            done += o.done();
            unknown += o.unknown();
            notDone.addAll(o.notDone());
            if (reason.isEmpty()) {
                reason = o.notDoneReason();
            }
            if (end == BulkEnd.COMPLETE) {
                end = o.end();
            }
            left = sum(left, o.left());
        }
        return new BulkOutcome(done, notDone, reason, end, left, unknown, mayRepeat);
    }

    // ---- helpers ------------------------------------------------------------

    /** Runs a call on a node; a queue the broker reports gone is looked up once more, as it may be recreated. */
    private <T> T retryOnceIfGone(NodeHandle node, ResourceId queue, Supplier<T> call) {
        try {
            return call.get();
        } catch (BrokerException e) {
            if (!ErrorReasons.RESOURCE_GONE.equals(e.reason())) {
                throw e;
            }
            cluster.forgetQueue(node, queue.name());
            return call.get();
        }
    }

    private NodeHandle oneNode(Scope scope, String message) {
        List<NodeHandle> nodes = cluster.nodes(scope);
        if (nodes.size() != 1) {
            throw Queries.invalid(message);
        }
        return nodes.getFirst();
    }

    private static void requireAddress(SendTarget.ToDestination d) {
        if (!d.destination().kind().equals(ArtemisKinds.ADDRESS)) {
            throw Queries.invalid("An Artemis destination is an " + ArtemisKinds.ADDRESS + ".");
        }
        if (d.partition().isPresent() || d.routingKey().isPresent()) {
            throw Queries.invalid("An Artemis address takes no partition and no routing key.");
        }
    }

    private static void requireQueue(ResourceId id) {
        if (!id.kind().equals(ArtemisKinds.QUEUE)) {
            throw Queries.invalid(
                    "Artemis holds messages in a queue, " + ArtemisKinds.QUEUE + "; not " + id.kind() + ".");
        }
    }

    private static void requireOk(JolokiaResponse res, NodeHandle node, String operation) {
        if (!res.ok()) {
            throw Errors.refusal(node.id(), res, operation);
        }
    }

    private static BrokerException gone(ResourceId resource, NodeHandle node) {
        return new BrokerException(
                Status.NOT_FOUND,
                ErrorInfo.of(ErrorReasons.RESOURCE_GONE),
                Dispatch.NOT_SENT,
                node.id(),
                resource + " is not on this node.");
    }
}
