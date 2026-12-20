package io.github.sudoitir.openbroker.activemq.internal.admin;

import io.github.sudoitir.openbroker.BrokerException;
import io.github.sudoitir.openbroker.ConnectOptions;
import io.github.sudoitir.openbroker.Deadline;
import io.github.sudoitir.openbroker.Dispatch;
import io.github.sudoitir.openbroker.ErrorInfo;
import io.github.sudoitir.openbroker.ErrorReasons;
import io.github.sudoitir.openbroker.Plane;
import io.github.sudoitir.openbroker.Status;
import io.github.sudoitir.openbroker.activemq.JolokiaResponse;
import io.github.sudoitir.openbroker.activemq.internal.ClusterContext;
import io.github.sudoitir.openbroker.activemq.internal.NodeHandle;
import io.github.sudoitir.openbroker.activemq.internal.ServingNode;
import io.github.sudoitir.openbroker.activemq.internal.jolokia.BrokerNames;
import io.github.sudoitir.openbroker.activemq.internal.jolokia.JolokiaClient;
import io.github.sudoitir.openbroker.activemq.internal.jolokia.JolokiaErrors;
import io.github.sudoitir.openbroker.activemq.internal.jolokia.NodeJolokia;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.jspecify.annotations.Nullable;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;

/** The management plane of one connection: a Jolokia client per node and the choice of the node to ask. */
final class Cluster {

    /** The node that answers as the live broker, with a client bound to it. */
    record Management(NodeHandle node, JolokiaClient client) {}

    /**
     * What one store group answered: the nodes asked, and either the live node or why there is none.
     *
     * @param nodes the nodes of the group that were asked
     * @param management the live node, or null when none answered
     * @param failure why none answered, or null when one did
     */
    record Live(
            ClusterContext.Group group,
            List<NodeHandle> nodes,
            @Nullable Management management,
            @Nullable BrokerException failure) {}

    private final ClusterContext context;
    private final ObjectMapper mapper = JsonMapper.builder().build();
    private final BrokerNames brokerNames;

    Cluster(ClusterContext context) {
        this.context = context;
        this.brokerNames = context.context()
                .shared("activemq.broker-names", NamesHolder.class, NamesHolder::new)
                .names();
    }

    ClusterContext context() {
        return context;
    }

    ConnectOptions options() {
        return context.options();
    }

    ServingNode serving() {
        return context.serving();
    }

    ObjectMapper mapper() {
        return mapper;
    }

    List<NodeHandle> nodes() {
        return context.nodes();
    }

    JolokiaClient jolokia(NodeHandle node) {
        return new JolokiaClient(
                Http.client(context.context(), context.options().tls().current()),
                node.jolokia()
                        .orElseThrow(() -> new BrokerException(
                                Status.FAILED_PRECONDITION,
                                ErrorInfo.of(
                                        ErrorReasons.ENDPOINT_NOT_FOUND,
                                        Map.of(JolokiaErrors.REMEDY, JolokiaErrors.REMOTE_ACCESS)),
                                Dispatch.NOT_SENT,
                                node.id(),
                                "This node declares no Jolokia endpoint, so it cannot be managed.")),
                node.id(),
                () -> context.credentials().forPlane(Plane.MANAGEMENT),
                mapper,
                brokerNames,
                context.options().interceptor(),
                context.options().clock(),
                context.options().timeouts(),
                context.options().maxResponseBytes());
    }

    NodeJolokia jolokia(NodeHandle node, Deadline deadline) {
        return new NodeJolokia(jolokia(node), () -> deadline);
    }

    /**
     * The first node, last-served first, whose broker answers as live ({@code Slave=false}). A node that does
     * not answer is skipped; when none does, the failure of the first one that was asked is thrown, since it
     * names the remedy. For a connection of several store groups, use {@link #live}.
     */
    Management management(Deadline deadline) {
        return management(deadline, context.nodes());
    }

    /**
     * As {@link #management(Deadline)}, among the given nodes only, which belong to one store group.
     *
     * @throws BrokerException {@code INVALID_ARGUMENT} when the nodes belong to more than one group
     */
    Management management(Deadline deadline, List<NodeHandle> among) {
        int groups = context.groups(among).size();
        if (groups > 1) {
            throw new BrokerException(
                    Status.INVALID_ARGUMENT,
                    ErrorInfo.of(ErrorReasons.INVALID_ARGUMENT),
                    Dispatch.NOT_SENT,
                    null,
                    "The nodes named belong to " + groups + " brokers of the network; scope the call to the nodes"
                            + " of one.");
        }
        return liveNode(deadline, among);
    }

    /**
     * The live node of every store group among {@code among}, in declared order: one entry per group, holding the
     * live node or the failure that group gave.
     */
    List<Live> live(Deadline deadline, List<NodeHandle> among) {
        List<Live> out = new ArrayList<>();
        for (ClusterContext.Group group : context.groups(among)) {
            List<NodeHandle> nodes =
                    among.stream().filter(n -> group.nodes().contains(n)).toList();
            try {
                out.add(new Live(group, nodes, liveNode(deadline, nodes), null));
            } catch (BrokerException e) {
                out.add(new Live(group, nodes, null, e));
            }
        }
        return out;
    }

    private Management liveNode(Deadline deadline, List<NodeHandle> among) {
        List<NodeHandle> declared =
                among.stream().filter(n -> n.jolokia().isPresent()).toList();
        if (declared.isEmpty()) {
            throw new BrokerException(
                    Status.FAILED_PRECONDITION,
                    ErrorInfo.of(
                            ErrorReasons.ENDPOINT_NOT_FOUND, Map.of(JolokiaErrors.REMEDY, JolokiaErrors.REMOTE_ACCESS)),
                    Dispatch.NOT_SENT,
                    null,
                    "No node of this connection declares a Jolokia endpoint, so the broker cannot be managed."
                            + " Messaging works without one.");
        }
        List<BrokerException> failures = new ArrayList<>();
        boolean standby = false;
        for (NodeHandle node : context.serving().dialOrder(declared)) {
            JolokiaClient client = jolokia(node);
            try {
                JolokiaResponse slave = client.readBrokerAttributes(deadline, "Slave");
                if (slave.ok()) {
                    if (!slave.attribute("Slave").asBoolean(false)) {
                        context.serving().served(node.id());
                        return new Management(node, client);
                    }
                    standby = true;
                } else {
                    failures.add(JolokiaErrors.refusal(node.id(), slave, "read the broker"));
                }
            } catch (BrokerException e) {
                failures.add(e);
            }
        }
        if (!failures.isEmpty()) {
            throw failures.getFirst();
        }
        throw new BrokerException(
                Status.UNAVAILABLE,
                ErrorInfo.of(ErrorReasons.UNREACHABLE),
                Dispatch.NOT_SENT,
                null,
                standby
                        ? "Every node that answers is a standby: no node holds the store lock yet."
                        : "No node answered.");
    }

    record NamesHolder(BrokerNames names) implements AutoCloseable {
        NamesHolder() {
            this(new BrokerNames());
        }

        @Override
        public void close() {}
    }
}
