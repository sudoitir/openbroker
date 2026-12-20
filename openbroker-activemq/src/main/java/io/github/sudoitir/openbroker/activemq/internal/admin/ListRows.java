package io.github.sudoitir.openbroker.activemq.internal.admin;

import io.github.sudoitir.openbroker.NodeId;
import io.github.sudoitir.openbroker.activemq.ActiveMqKinds;
import io.github.sudoitir.openbroker.activemq.internal.DeadLetters;
import io.github.sudoitir.openbroker.activemq.internal.jolokia.MBeans;
import io.github.sudoitir.openbroker.model.AttributeKey;
import io.github.sudoitir.openbroker.model.Attributes;
import io.github.sudoitir.openbroker.model.Delivery;
import io.github.sudoitir.openbroker.model.DeliveryModes;
import io.github.sudoitir.openbroker.model.KindId;
import io.github.sudoitir.openbroker.model.MetricKeys;
import io.github.sudoitir.openbroker.model.MetricValue;
import io.github.sudoitir.openbroker.model.Placement;
import io.github.sudoitir.openbroker.model.Resource;
import io.github.sudoitir.openbroker.model.ResourceId;
import io.github.sudoitir.openbroker.model.ResourcePath;
import io.github.sudoitir.openbroker.model.RouteClass;
import io.github.sudoitir.openbroker.model.RouteEndpoint;
import io.github.sudoitir.openbroker.model.StandardAttributes;
import java.net.URI;
import java.net.URISyntaxException;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.jspecify.annotations.Nullable;
import tools.jackson.databind.JsonNode;

/** Turns the attributes of broker MBeans into resources. Pure: nothing here talks to a broker. */
public final class ListRows {

    /** What the broker names its own bookkeeping destinations with; they are not the user's. */
    static final String ADVISORY_PREFIX = "ActiveMQ.Advisory.";

    private static final String BLOCKED = "activemq.blocked";
    private static final String SLOW = "activemq.slow";
    private static final String CLIENT_ID_VIEW = "clientId";

    private ListRows() {}

    /**
     * The resources of one kind from the MBeans a search found, each with its object name and its attributes.
     * A connection is registered under two views, by client id and by remote address; it is listed once.
     */
    public static List<Resource> parse(KindId kind, Map<String, JsonNode> mbeans, NodeId node, Instant observedAt) {
        List<Resource> out = new ArrayList<>();
        Set<String> seenConnections = new HashSet<>();
        if (kind.equals(ActiveMqKinds.CONNECTION)) {
            for (int pass = 0; pass < 2; pass++) {
                for (Map.Entry<String, JsonNode> e : mbeans.entrySet()) {
                    boolean byClient =
                            CLIENT_ID_VIEW.equals(MBeans.keys(e.getKey()).get("connectionViewType"));
                    if (byClient != (pass == 0)) {
                        continue;
                    }
                    String id = text(e.getValue(), "ConnectionId");
                    if (id != null && !seenConnections.add(id)) {
                        continue;
                    }
                    Resource row = row(kind, e.getKey(), e.getValue(), node, observedAt);
                    if (row != null) {
                        out.add(row);
                    }
                }
            }
            return out;
        }
        for (Map.Entry<String, JsonNode> e : mbeans.entrySet()) {
            Resource row = row(kind, e.getKey(), e.getValue(), node, observedAt);
            if (row != null) {
                out.add(row);
            }
        }
        return out;
    }

    private static @Nullable Resource row(KindId kind, String objectName, JsonNode a, NodeId node, Instant observedAt) {
        Attributes.Builder attributes = Attributes.builder();
        Map<String, String> keys = MBeans.keys(objectName);
        ResourcePath path;
        if (kind.equals(ActiveMqKinds.QUEUE)) {
            path = queue(a, attributes);
        } else if (kind.equals(ActiveMqKinds.TOPIC)) {
            path = topic(a, attributes);
        } else if (kind.equals(ActiveMqKinds.DURABLE_SUBSCRIPTION)) {
            path = durable(a, attributes);
        } else if (kind.equals(ActiveMqKinds.CONNECTION)) {
            path = connection(keys, a, attributes);
        } else if (kind.equals(ActiveMqKinds.CONSUMER)) {
            path = client(keys, "consumerId", a, attributes, true);
        } else if (kind.equals(ActiveMqKinds.PRODUCER)) {
            path = client(keys, "producerId", a, attributes, false);
        } else if (kind.equals(ActiveMqKinds.NETWORK_BRIDGE)) {
            path = bridge(keys, a, attributes);
        } else {
            return null;
        }
        if (path == null) {
            return null;
        }
        return new Resource(
                new ResourceId(kind, path),
                attributes.build(),
                List.of(),
                List.of(Placement.instance(node, Attributes.empty())),
                observedAt);
    }

    private static @Nullable ResourcePath queue(JsonNode a, Attributes.Builder out) {
        String name = text(a, "Name");
        if (name == null || name.startsWith(ADVISORY_PREFIX)) {
            return null;
        }
        out.put(StandardAttributes.DURABLE, true)
                .put(StandardAttributes.PAUSED, flag(a, "Paused"))
                .put(StandardAttributes.DELIVERY, new DeliveryModes(Set.of(Delivery.POINT_TO_POINT)))
                .putRaw(ActiveMqKinds.DEAD_LETTER, DeadLetters.is(name, flag(a, "DLQ")));
        metric(out, MetricKeys.BACKLOG, a, "QueueSize");
        metric(out, MetricKeys.CONSUMER_COUNT, a, "ConsumerCount");
        metric(out, MetricKeys.PRODUCER_COUNT, a, "ProducerCount");
        metric(out, MetricKeys.IN_FLIGHT, a, "InFlightCount");
        metric(out, MetricKeys.ENQUEUED, a, "EnqueueCount");
        metric(out, MetricKeys.ACKNOWLEDGED, a, "DequeueCount");
        metric(out, MetricKeys.EXPIRED, a, "ExpiredCount");
        if (a.path("ProducerFlowControl").isBoolean()) {
            out.putRaw(
                    ActiveMqKinds.PRODUCER_FLOW_CONTROL,
                    a.get("ProducerFlowControl").asBoolean());
        }
        number(out, ActiveMqKinds.MEMORY_LIMIT_BYTES, a, "MemoryLimit");
        number(out, ActiveMqKinds.MAX_BROWSE_PAGE_SIZE, a, "MaxBrowsePageSize");
        return ResourcePath.of(name);
    }

    private static @Nullable ResourcePath topic(JsonNode a, Attributes.Builder out) {
        String name = text(a, "Name");
        if (name == null || name.startsWith(ADVISORY_PREFIX)) {
            return null;
        }
        out.put(StandardAttributes.DELIVERY, new DeliveryModes(Set.of(Delivery.PUBLISH_SUBSCRIBE)));
        metric(out, MetricKeys.CONSUMER_COUNT, a, "ConsumerCount");
        metric(out, MetricKeys.PRODUCER_COUNT, a, "ProducerCount");
        metric(out, MetricKeys.ENQUEUED, a, "EnqueueCount");
        metric(out, MetricKeys.ACKNOWLEDGED, a, "DequeueCount");
        metric(out, MetricKeys.EXPIRED, a, "ExpiredCount");
        return ResourcePath.of(name);
    }

    private static @Nullable ResourcePath durable(JsonNode a, Attributes.Builder out) {
        String topic = text(a, "DestinationName");
        String client = text(a, "ClientId");
        String name = text(a, "SubscriptionName");
        if (topic == null || client == null || name == null) {
            return null;
        }
        id(out, StandardAttributes.PARENT, ActiveMqKinds.TOPIC, topic);
        out.putRaw(ActiveMqKinds.CLIENT_ID, client).putRaw(ActiveMqKinds.SUBSCRIPTION_NAME, name);
        put(out, StandardAttributes.FILTER, text(a, "Selector"));
        out.put(StandardAttributes.DURABLE, true);
        metric(out, MetricKeys.BACKLOG, a, "PendingQueueSize");
        metric(out, MetricKeys.IN_FLIGHT, a, "DispatchedQueueSize");
        metric(out, MetricKeys.ENQUEUED, a, "EnqueueCounter");
        metric(out, MetricKeys.ACKNOWLEDGED, a, "DequeueCounter");
        return ResourcePath.of(topic, client, name);
    }

    /**
     * A bridge, named by its network connector and the broker it reaches, so two connectors to one broker are two
     * bridges; a bridge that does not say which broker it reaches is not listed.
     */
    private static @Nullable ResourcePath bridge(Map<String, String> keys, JsonNode a, Attributes.Builder out) {
        String remote = text(a, "RemoteBrokerName");
        if (remote == null) {
            return null;
        }
        out.put(StandardAttributes.ROUTE_CLASS, RouteClass.LINK);
        out.put(
                StandardAttributes.ROUTE_TARGET,
                new RouteEndpoint.Remote(remoteUri(text(a, "RemoteAddress"), remote), remote));
        String connector = keys.get("networkConnectorName");
        if (connector != null) {
            out.putRaw(ActiveMqKinds.NETWORK_CONNECTOR, connector);
        }
        out.putRaw(ActiveMqKinds.DUPLEX, flag(a, "CreatedByDuplex"));
        reported(out, MetricKeys.ENQUEUED, a, "EnqueueCounter");
        reported(out, MetricKeys.ACKNOWLEDGED, a, "DequeueCounter");
        return connector == null ? ResourcePath.of(remote) : ResourcePath.of(connector, remote);
    }

    /**
     * The address of the remote broker as the bridge reports it: a URI when it is one, otherwise a host and port
     * (possibly after a leading slash or a host name and slash), which is read as {@code tcp}. A bridge that
     * reports nothing usable is named by the remote broker alone.
     */
    private static URI remoteUri(@Nullable String reported, String broker) {
        if (reported != null) {
            String address = reported.strip();
            if (!address.contains("://")) {
                address = "tcp://" + address.substring(address.lastIndexOf('/') + 1);
            }
            try {
                URI uri = new URI(address);
                if (uri.getHost() != null) {
                    return uri;
                }
            } catch (URISyntaxException e) {
                // reported below
            }
        }
        return URI.create("urn:activemq:broker:" + URLEncoder.encode(broker, StandardCharsets.UTF_8));
    }

    private static @Nullable ResourcePath connection(Map<String, String> keys, JsonNode a, Attributes.Builder out) {
        String name = keys.get("connectionName");
        if (name == null) {
            return null;
        }
        out.put(StandardAttributes.PROTOCOL, "openwire");
        put(out, StandardAttributes.REMOTE_ADDRESS, text(a, "RemoteAddress"));
        put(out, StandardAttributes.CLIENT_ID, text(a, "ClientId"));
        put(out, StandardAttributes.PRINCIPAL, text(a, "UserName"));
        if (a.path("ConnectedTimestamp").isNumber()) {
            out.put(
                    StandardAttributes.CREATED_AT,
                    Instant.ofEpochMilli(a.get("ConnectedTimestamp").asLong()));
        }
        out.putRaw(BLOCKED, flag(a, "Blocked")).putRaw(SLOW, flag(a, "Slow"));
        out.put(MetricKeys.CONSUMER_COUNT, MetricValue.exact(size(a, "Consumers")));
        out.put(MetricKeys.PRODUCER_COUNT, MetricValue.exact(size(a, "Producers")));
        return ResourcePath.of(name);
    }

    private static @Nullable ResourcePath client(
            Map<String, String> keys, String idKey, JsonNode a, Attributes.Builder out, boolean consumer) {
        String client = keys.get("clientId");
        String id = keys.get(idKey);
        String destination = text(a, "DestinationName");
        if (consumer && a.has("Active") && !flag(a, "Active")) {
            return null; // an offline durable subscription is a subscription, not a consumer
        }
        if (client == null || id == null || (destination != null && destination.startsWith(ADVISORY_PREFIX))) {
            return null;
        }
        String connection = connectionOf(a.path("Connection"), client);
        id(out, StandardAttributes.PARENT, ActiveMqKinds.CONNECTION, connection);
        if (destination != null) {
            KindId kind = flag(a, "DestinationTopic") ? ActiveMqKinds.TOPIC : ActiveMqKinds.QUEUE;
            id(out, StandardAttributes.DESTINATION, kind, destination);
            if (consumer && kind.equals(ActiveMqKinds.QUEUE)) {
                id(out, StandardAttributes.SUBSCRIPTION, ActiveMqKinds.QUEUE, destination);
            }
        }
        out.putRaw(ActiveMqKinds.CLIENT_ID, client);
        put(out, StandardAttributes.PRINCIPAL, text(a, "UserName"));
        if (consumer) {
            put(out, StandardAttributes.FILTER, text(a, "Selector"));
            String sub = text(a, "SubscriptionName");
            if (sub != null && flag(a, "Durable")) {
                out.putRaw(ActiveMqKinds.SUBSCRIPTION_NAME, sub);
            }
            metric(out, MetricKeys.IN_FLIGHT, a, "DispatchedQueueSize");
            metric(out, MetricKeys.DELIVERED, a, "DispatchedCounter");
            metric(out, MetricKeys.ACKNOWLEDGED, a, "DequeueCounter");
        }
        return ResourcePath.of(client, id);
    }

    /** The name of the connection a consumer or producer hangs off, from the object name it points at. */
    private static String connectionOf(JsonNode reference, String fallback) {
        String objectName = reference.path("objectName").asString("");
        String name = objectName.isEmpty() ? null : MBeans.keys(objectName).get("connectionName");
        return name == null ? fallback : name;
    }

    static @Nullable String text(@Nullable JsonNode row, String field) {
        JsonNode v = row == null ? null : row.get(field);
        if (v == null || v.isNull()) {
            return null;
        }
        String s = v.asString();
        return s.isBlank() ? null : s;
    }

    static long num(@Nullable JsonNode row, String field) {
        JsonNode v = row == null ? null : row.get(field);
        if (v == null || v.isNull()) {
            return 0L;
        }
        if (v.isNumber()) {
            return v.asLong();
        }
        try {
            return Long.parseLong(v.asString().trim());
        } catch (NumberFormatException e) {
            return 0L;
        }
    }

    static boolean flag(@Nullable JsonNode row, String field) {
        JsonNode v = row == null ? null : row.get(field);
        return v != null && !v.isNull() && (v.isBoolean() ? v.asBoolean() : Boolean.parseBoolean(v.asString()));
    }

    /** A counter the broker reported; one it did not report stays absent rather than becoming 0. */
    private static void reported(Attributes.Builder out, AttributeKey<MetricValue> key, JsonNode row, String field) {
        JsonNode v = row.get(field);
        if (v != null && v.isNumber()) {
            out.put(key, MetricValue.exact(v.asLong()));
        }
    }

    private static long size(JsonNode row, String field) {
        JsonNode v = row.get(field);
        return v != null && v.isArray() ? v.size() : 0L;
    }

    private static void metric(Attributes.Builder out, AttributeKey<MetricValue> key, JsonNode row, String field) {
        out.put(key, MetricValue.exact(num(row, field)));
    }

    /** A raw number the broker reported; an attribute it did not report stays absent rather than becoming 0. */
    private static void number(Attributes.Builder out, String key, JsonNode row, String field) {
        JsonNode v = row.get(field);
        if (v != null && v.isNumber()) {
            out.putRaw(key, v.asLong());
        }
    }

    private static void put(Attributes.Builder out, AttributeKey<String> key, @Nullable String value) {
        if (value != null) {
            out.put(key, value);
        }
    }

    private static void id(Attributes.Builder out, AttributeKey<ResourceId> key, KindId kind, String name) {
        out.put(key, new ResourceId(kind, ResourcePath.of(name)));
    }
}
