package io.github.sudoitir.openbroker.activemq.internal.messaging;

import io.github.sudoitir.openbroker.BrokerException;
import io.github.sudoitir.openbroker.Outcome;
import io.github.sudoitir.openbroker.Permit;
import io.github.sudoitir.openbroker.Status;
import io.github.sudoitir.openbroker.activemq.internal.ClusterContext;
import io.github.sudoitir.openbroker.activemq.internal.NodeHandle;
import io.github.sudoitir.openbroker.activemq.internal.openwire.LinkErrors;
import io.github.sudoitir.openbroker.activemq.internal.openwire.OpenWireConnections;
import io.github.sudoitir.openbroker.model.ResourceId;
import io.github.sudoitir.openbroker.model.Scope;
import java.util.List;
import java.util.Optional;
import org.apache.activemq.ActiveMQConnection;

/**
 * Finds the serving member of a store group. A standby opens no transport connector until it holds the store's lock,
 * so the first node that completes the OpenWire handshake is the one serving. The node that served last in a group is
 * tried first, then the rest of the group in their declared order.
 */
final class Serving {

    /** A connection and the node it reached. */
    record Dialed(ActiveMQConnection connection, NodeHandle node) {}

    private Serving() {}

    /**
     * Dials the nodes {@code scope} names until one answers: a group at a time, the group that served last first.
     *
     * @param operation the name the interceptor admits each attempt under; empty when the caller is itself an
     *     admitted call (a recovery attempt)
     * @param target the resource the dial is for, when there is one
     * @throws BrokerException the last node's failure; an account the broker rejects ends the search at once, since
     *     every node of the connection shares its accounts
     */
    static Dialed dial(Links links, Scope scope, int prefetch, Optional<String> operation, Optional<ResourceId> target)
            throws BrokerException {
        return dial(links, links.cluster().dialOrder(scope), prefetch, operation, target);
    }

    /** Dials {@code order} until one answers. */
    static Dialed dial(
            Links links, List<NodeHandle> order, int prefetch, Optional<String> operation, Optional<ResourceId> target)
            throws BrokerException {
        ClusterContext cluster = links.cluster();
        BrokerException last = null;
        for (NodeHandle node : order) {
            Permit permit = operation.map(op -> links.admit(node, op, target)).orElse(null);
            try {
                ActiveMQConnection connection = OpenWireConnections.dial(cluster, node, prefetch);
                cluster.serving().served(node.id());
                if (permit != null) {
                    permit.complete(Outcome.succeeded(), Optional.empty());
                }
                return new Dialed(connection, node);
            } catch (BrokerException e) {
                if (permit != null) {
                    permit.complete(Outcome.failed(e), Optional.empty());
                }
                if (e.status() != Status.UNAVAILABLE) {
                    throw e;
                }
                last = e;
            } finally {
                if (permit != null) {
                    permit.close();
                }
            }
        }
        throw last != null ? last : LinkErrors.down(order.getFirst().id(), "No node answers.", null);
    }
}
