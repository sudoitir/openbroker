package io.github.sudoitir.openbroker.activemq.internal;

import io.github.sudoitir.openbroker.BrokerException;
import io.github.sudoitir.openbroker.Dispatch;
import io.github.sudoitir.openbroker.ErrorInfo;
import io.github.sudoitir.openbroker.ErrorReasons;
import io.github.sudoitir.openbroker.NodeId;
import io.github.sudoitir.openbroker.Status;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicReference;
import org.jspecify.annotations.Nullable;

/**
 * The node of the shared-store group that served last, shared by the management and data planes, so that both dial it
 * first. Thread-safe.
 */
public final class ServingNode {

    private final AtomicReference<@Nullable NodeId> last = new AtomicReference<>();

    /** The node that served last, if any has. */
    public Optional<NodeId> last() {
        return Optional.ofNullable(last.get());
    }

    /** Records that {@code node} served. */
    public void served(NodeId node) {
        last.set(node);
    }

    /** {@code declared} with the node that served last first, and the rest in their declared order. */
    public List<NodeHandle> dialOrder(List<NodeHandle> declared) {
        NodeId first = last.get();
        List<NodeHandle> order = new ArrayList<>(declared.size());
        for (NodeHandle node : declared) {
            if (node.id().equals(first)) {
                order.add(node);
            }
        }
        for (NodeHandle node : declared) {
            if (!node.id().equals(first)) {
                order.add(node);
            }
        }
        return List.copyOf(order);
    }

    /**
     * The failure for two nodes of one shared-store group that both serve: a split store, or nodes that are not one
     * group. Nothing is sent to either.
     */
    public static BrokerException twoServing(NodeId first, NodeId second) {
        return new BrokerException(
                Status.FAILED_PRECONDITION,
                ErrorInfo.of(ErrorReasons.PRECONDITION_FAILED),
                Dispatch.NOT_SENT,
                null,
                "Nodes " + first + " and " + second + " both serve, but the declared nodes are one shared-store group,"
                        + " in which only one node holds the lock. Declare only the nodes that share one store.");
    }
}
