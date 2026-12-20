package io.github.sudoitir.openbroker.activemq.internal;

import io.github.sudoitir.openbroker.BrokerException;
import io.github.sudoitir.openbroker.ClusterSpec;
import io.github.sudoitir.openbroker.ConnectOptions;
import io.github.sudoitir.openbroker.CredentialSource;
import io.github.sudoitir.openbroker.Dispatch;
import io.github.sudoitir.openbroker.ErrorInfo;
import io.github.sudoitir.openbroker.ErrorReasons;
import io.github.sudoitir.openbroker.NodeId;
import io.github.sudoitir.openbroker.NodeSpec;
import io.github.sudoitir.openbroker.Status;
import io.github.sudoitir.openbroker.activemq.ActiveMqOptions;
import io.github.sudoitir.openbroker.model.Scope;
import io.github.sudoitir.openbroker.model.Shard;
import io.github.sudoitir.openbroker.spi.DriverContext;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

/**
 * What every facet of one connection shares: the declared nodes and the store groups they form (each group is one
 * broker of the network), the node of each group that served last, the credentials and the caller's options. Thread-safe; {@link #reconfigure} replaces the nodes and
 * options at once.
 */
public final class ClusterContext {

    private final CredentialSource credentials;
    private final DriverContext context;
    private final ServingNode serving;
    private final AtomicReference<State> state;

    /** The nodes that share one message store; at most one of them serves. */
    public record Group(String id, List<NodeHandle> nodes) {}

    private record State(
            ClusterSpec spec,
            Map<NodeId, NodeHandle> nodes,
            List<Group> groups,
            Map<NodeId, Group> byNode,
            Duration watchInterval) {}

    public ClusterContext(ClusterSpec spec, CredentialSource credentials, DriverContext context) {
        this.credentials = credentials;
        this.context = context;
        this.state = new AtomicReference<>(index(spec));
        this.serving = new ServingNode(id -> {
            Group group = state.get().byNode().get(id);
            return group == null ? id.value() : group.id();
        });
    }

    public void reconfigure(ClusterSpec spec) {
        this.state.set(index(spec));
    }

    public ClusterSpec spec() {
        return state.get().spec();
    }

    public CredentialSource credentials() {
        return credentials;
    }

    public DriverContext context() {
        return context;
    }

    public ConnectOptions options() {
        return context.options();
    }

    /** The node of each group that served last, shared by both planes. */
    public ServingNode serving() {
        return serving;
    }

    /** How often the watch polls. */
    public Duration watchInterval() {
        return state.get().watchInterval();
    }

    /** Every declared node, in the order the caller gave them. */
    public List<NodeHandle> nodes() {
        return List.copyOf(state.get().nodes().values());
    }

    /** The store groups, in the order of their first node. */
    public List<Group> groups() {
        return state.get().groups();
    }

    /**
     * The group of node {@code id}.
     *
     * @throws BrokerException {@code NOT_FOUND}, request not sent, when this connection has no such node
     */
    public Group groupOf(NodeId id) {
        node(id);
        return state.get().byNode().get(id);
    }

    /** The groups {@code among} belong to, in the order of their first node. */
    public List<Group> groups(List<NodeHandle> among) {
        State current = state.get();
        List<Group> out = new ArrayList<>();
        for (Group group : current.groups()) {
            if (among.stream().anyMatch(n -> group.nodes().contains(n))) {
                out.add(group);
            }
        }
        return out;
    }

    /**
     * The nodes to dial for work scoped to {@code scope}, a group at a time: the nodes of each group the scope
     * names, the group that served last first and the others in declared order, each with its last-served node first.
     */
    public List<NodeHandle> dialOrder(Scope scope) {
        List<NodeHandle> out = new ArrayList<>();
        orderedGroups(scope).forEach(g -> out.addAll(serving.dialOrder(g.nodes())));
        return out;
    }

    /** The groups {@code scope} names: the one that served last first, and the others in declared order. */
    public List<Group> orderedGroups(Scope scope) {
        List<Group> groups = new ArrayList<>(groups(nodes(scope)));
        String lastGroup = serving.lastGroup().orElse(null);
        groups.sort((a, b) -> Boolean.compare(!a.id().equals(lastGroup), !b.id().equals(lastGroup)));
        return groups;
    }

    /** The nodes a scope names, in the order the caller gave them. */
    public List<NodeHandle> nodes(Scope scope) {
        return switch (scope) {
            case Scope.Whole w -> nodes();
            case Scope.Shards s -> {
                List<NodeHandle> out = new ArrayList<>();
                for (Shard shard : s.shards()) {
                    if (!(shard instanceof Shard.NodeInstance n)) {
                        throw Refusals.invalid("ActiveMQ Classic has no partitions; scope work to node instances.");
                    }
                    out.add(node(n.node()));
                }
                yield out;
            }
        };
    }

    /**
     * The declared node {@code id}.
     *
     * @throws BrokerException {@code NOT_FOUND}, request not sent, when this connection has no such node
     */
    public NodeHandle node(NodeId id) {
        NodeHandle handle = state.get().nodes().get(id);
        if (handle == null) {
            throw new BrokerException(
                    Status.NOT_FOUND,
                    ErrorInfo.of(ErrorReasons.INVALID_ARGUMENT),
                    Dispatch.NOT_SENT,
                    id,
                    "This connection has no node " + id + ".");
        }
        return handle;
    }

    private static State index(ClusterSpec spec) {
        Map<NodeId, NodeHandle> nodes = new LinkedHashMap<>();
        for (NodeSpec node : spec.nodes()) {
            nodes.put(node.id(), NodeHandle.of(node));
        }
        List<Group> groups = new ArrayList<>();
        Map<NodeId, Group> byNode = new LinkedHashMap<>();
        for (List<NodeId> ids : StoreGroups.of(spec)) {
            Group group =
                    new Group(StoreGroups.id(ids), ids.stream().map(nodes::get).toList());
            groups.add(group);
            ids.forEach(id -> byNode.put(id, group));
        }
        return new State(
                spec,
                Collections.unmodifiableMap(nodes),
                List.copyOf(groups),
                Collections.unmodifiableMap(byNode),
                ActiveMqOptions.watchInterval(spec));
    }
}
