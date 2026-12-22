package io.github.sudoitir.openbroker.activemq.internal.admin;

import io.github.sudoitir.openbroker.Deadline;
import io.github.sudoitir.openbroker.Endpoint;
import io.github.sudoitir.openbroker.NodeId;
import io.github.sudoitir.openbroker.Partial;
import io.github.sudoitir.openbroker.Plane;
import io.github.sudoitir.openbroker.activemq.ActiveMqKinds;
import io.github.sudoitir.openbroker.activemq.ActiveMqMetricKeys;
import io.github.sudoitir.openbroker.activemq.ActiveMqOptions;
import io.github.sudoitir.openbroker.activemq.JolokiaResponse;
import io.github.sudoitir.openbroker.activemq.internal.ClusterContext;
import io.github.sudoitir.openbroker.activemq.internal.NodeHandle;
import io.github.sudoitir.openbroker.activemq.internal.ServingNode;
import io.github.sudoitir.openbroker.activemq.internal.jolokia.JolokiaErrors;
import io.github.sudoitir.openbroker.model.AttributeKey;
import io.github.sudoitir.openbroker.model.Attributes;
import io.github.sudoitir.openbroker.model.ClusterMember;
import io.github.sudoitir.openbroker.model.Condition;
import io.github.sudoitir.openbroker.model.ConditionStatus;
import io.github.sudoitir.openbroker.model.ConditionTypes;
import io.github.sudoitir.openbroker.model.Designation;
import io.github.sudoitir.openbroker.model.Membership;
import io.github.sudoitir.openbroker.model.MetricKeys;
import io.github.sudoitir.openbroker.model.MetricValue;
import io.github.sudoitir.openbroker.model.NodeDescription;
import io.github.sudoitir.openbroker.model.NodeFunction;
import io.github.sudoitir.openbroker.model.Nodes;
import io.github.sudoitir.openbroker.model.Scope;
import io.github.sudoitir.openbroker.model.Serving;
import io.github.sudoitir.openbroker.support.Deadlines;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import org.jspecify.annotations.Nullable;
import tools.jackson.databind.JsonNode;

/**
 * The declared nodes as the brokers of a network: each store group is one broker, of whose nodes at most one holds
 * the lock and answers as live ({@code Slave=false}); the others are standbys. A pair shares no id the broker
 * reports, so the caller declares it.
 */
public final class ActiveMqNodes implements Nodes {

    private static final String[] ATTRIBUTES = {
        "Slave",
        "BrokerName",
        "BrokerId",
        "BrokerVersion",
        "TotalConnectionsCount",
        "UptimeMillis",
        "MemoryLimit",
        "MemoryPercentUsage",
        "StoreLimit",
        "StorePercentUsage",
        "TempLimit",
        "TempPercentUsage",
        "Persistent",
        "TransportConnectors"
    };

    private final Cluster cluster;

    ActiveMqNodes(Cluster cluster) {
        this.cluster = cluster;
    }

    @Override
    public Partial<List<NodeDescription>> describe(Scope scope) {
        Deadline deadline = Deadlines.current(cluster.options());
        Partial<List<NodeDescription>> read = Fanout.each(
                cluster.context().nodes(scope), cluster.options(), node -> List.of(describe(node, deadline)));
        Map<String, NodeId> live = new LinkedHashMap<>();
        for (NodeDescription d : read.value()) {
            if (d.membership().serving() == Serving.ACTIVE) {
                String group = d.membership().group().orElseThrow();
                NodeId other = live.putIfAbsent(group, d.node());
                if (other != null) {
                    throw ServingNode.twoServing(other, d.node(), group);
                }
            }
        }
        live.values().forEach(cluster.serving()::served);
        return read;
    }

    @Override
    public Partial<List<ClusterMember>> members(Scope scope) {
        List<NodeHandle> nodes = cluster.context().nodes(scope);
        List<ClusterMember> members = new ArrayList<>();
        for (ClusterContext.Group group : cluster.context().groups(nodes)) {
            List<ClusterMember.Replica> replicas = new ArrayList<>();
            for (NodeHandle node : nodes) {
                if (group.nodes().contains(node)) {
                    replicas.add(new ClusterMember.Replica(
                            Designation.NONE, new Endpoint(Plane.DATA, ActiveMqOptions.OPENWIRE, node.openwire())));
                }
            }
            members.add(new ClusterMember(group.id(), replicas, Attributes.empty()));
        }
        return Partial.complete(members, nodes.stream().map(NodeHandle::id).toList());
    }

    private NodeDescription describe(NodeHandle node, Deadline deadline) {
        JolokiaResponse response = cluster.jolokia(node).readBrokerAttributes(deadline, ATTRIBUTES);
        if (!response.ok()) {
            throw JolokiaErrors.refusal(node.id(), response, "read the broker");
        }
        JsonNode value = response.value();
        Boolean slave = bool(value, "Slave");
        Serving serving = slave == null ? Serving.UNKNOWN : slave ? Serving.STANDBY : Serving.ACTIVE;
        Attributes.Builder attributes = Attributes.builder();
        long connections = number(value, "TotalConnectionsCount");
        long uptime = number(value, "UptimeMillis");
        if (connections >= 0) {
            attributes.put(MetricKeys.NODE_CONNECTION_COUNT, MetricValue.exact(connections));
        }
        if (uptime >= 0) {
            attributes.put(MetricKeys.NODE_UPTIME, MetricValue.exact(uptime / 1000.0));
        }
        usage(attributes, value, "Memory", MetricKeys.NODE_MEMORY_USED, MetricKeys.NODE_MEMORY_LIMIT);
        usage(attributes, value, "Store", MetricKeys.NODE_STORE_USED, MetricKeys.NODE_STORE_LIMIT);
        usage(attributes, value, "Temp", ActiveMqMetricKeys.TEMP_STORE_USED, ActiveMqMetricKeys.TEMP_STORE_LIMIT);
        Boolean persistent = bool(value, "Persistent");
        if (persistent != null) {
            attributes.putRaw(ActiveMqKinds.PERSISTENT, persistent);
        }
        Map<String, String> connectors = connectors(value);
        if (!connectors.isEmpty()) {
            attributes.putRaw(ActiveMqKinds.TRANSPORT_CONNECTORS, connectors);
        }
        List<Endpoint> endpoints = new ArrayList<>();
        node.jolokia()
                .ifPresent(
                        uri -> endpoints.add(new Endpoint(Plane.MANAGEMENT, ActiveMqOptions.JOLOKIA, uri.toString())));
        endpoints.add(new Endpoint(Plane.DATA, ActiveMqOptions.OPENWIRE, node.openwire()));
        String name = text(value, "BrokerName");
        return new NodeDescription(
                node.id(),
                name == null ? "" : name,
                new Membership(
                        Optional.of(cluster.context().groupOf(node.id()).id()),
                        Designation.NONE,
                        serving,
                        Optional.empty()),
                Set.of(NodeFunction.BROKER),
                endpoints,
                Optional.ofNullable(text(value, "BrokerVersion")),
                List.of(new Condition(
                        ConditionTypes.SERVING,
                        slave == null ? ConditionStatus.UNKNOWN : slave ? ConditionStatus.FALSE : ConditionStatus.TRUE,
                        "",
                        slave != null && slave ? "A standby holds no lock and serves no client." : "",
                        Optional.empty())),
                attributes.build(),
                Optional.ofNullable(response.timestamp()).map(Instant::ofEpochSecond));
    }

    /**
     * A usage the broker reports as a limit in bytes and a whole percentage of it. The bytes used are derived, so they
     * are an estimate to within one percent of the limit. A limit of zero or less means none, and leaves both out.
     */
    private static void usage(
            Attributes.Builder attributes,
            @Nullable JsonNode value,
            String prefix,
            AttributeKey<MetricValue> usedKey,
            AttributeKey<MetricValue> limitKey) {
        long limit = number(value, prefix + "Limit");
        long percent = number(value, prefix + "PercentUsage");
        if (limit <= 0) {
            return;
        }
        attributes.put(limitKey, MetricValue.exact(limit));
        if (percent >= 0) {
            attributes.put(usedKey, MetricValue.estimate(limit * (percent / 100.0)));
        }
    }

    /** Each connector's address without what follows it: the options of a connector can hold a key store's password. */
    private static Map<String, String> connectors(@Nullable JsonNode value) {
        Map<String, String> out = new TreeMap<>();
        JsonNode connectors = value == null ? null : value.get("TransportConnectors");
        if (connectors != null && connectors.isObject()) {
            connectors.properties().forEach(connector -> {
                String uri = connector.getValue().asString("");
                int options = uri.indexOf('?');
                out.put(connector.getKey(), options < 0 ? uri : uri.substring(0, options));
            });
        }
        return Map.copyOf(out);
    }

    private static @Nullable Boolean bool(@Nullable JsonNode value, String field) {
        JsonNode v = value == null ? null : value.get(field);
        return v == null || v.isNull() ? null : v.asBoolean();
    }

    private static long number(@Nullable JsonNode value, String field) {
        JsonNode v = value == null ? null : value.get(field);
        return v == null || !v.isNumber() ? -1L : v.asLong();
    }

    private static @Nullable String text(@Nullable JsonNode value, String field) {
        JsonNode v = value == null ? null : value.get(field);
        return v == null || v.isNull() ? null : v.asString();
    }
}
