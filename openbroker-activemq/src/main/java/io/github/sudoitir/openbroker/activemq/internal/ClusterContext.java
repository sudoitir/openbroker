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
 * What every facet of one connection shares: the declared nodes, which are one shared-store group, the node that
 * served last, the credentials and the caller's options. Thread-safe; {@link #reconfigure} replaces the nodes and
 * options at once.
 */
public final class ClusterContext {

    private final CredentialSource credentials;
    private final DriverContext context;
    private final ServingNode serving = new ServingNode();
    private final AtomicReference<State> state;

    private record State(ClusterSpec spec, Map<NodeId, NodeHandle> nodes, Duration watchInterval) {}

    public ClusterContext(ClusterSpec spec, CredentialSource credentials, DriverContext context) {
        this.credentials = credentials;
        this.context = context;
        this.state = new AtomicReference<>(index(spec));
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

    /** The node that served last, shared by both planes. */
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
        return new State(spec, Collections.unmodifiableMap(nodes), ActiveMqOptions.watchInterval(spec));
    }
}
