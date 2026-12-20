package io.github.sudoitir.openbroker.activemq.internal;

import io.github.sudoitir.openbroker.BrokerException;
import io.github.sudoitir.openbroker.Dispatch;
import io.github.sudoitir.openbroker.ErrorInfo;
import io.github.sudoitir.openbroker.ErrorReasons;
import io.github.sudoitir.openbroker.NodeId;
import io.github.sudoitir.openbroker.Status;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import org.jspecify.annotations.Nullable;

/**
 * The node of each store group that served last, shared by the management and data planes, so that both dial it
 * first. Thread-safe.
 */
public final class ServingNode {

    private final Function<NodeId, String> groupOf;
    private final Map<String, NodeId> byGroup = new ConcurrentHashMap<>();
    private final AtomicReference<@Nullable NodeId> last = new AtomicReference<>();

    /** @param groupOf the id of the store group a node belongs to */
    public ServingNode(Function<NodeId, String> groupOf) {
        this.groupOf = groupOf;
    }

    /** The node that served last in any group, if any has. */
    public Optional<NodeId> last() {
        return Optional.ofNullable(last.get());
    }

    /** The node of {@code group} that served last, if any has. */
    public Optional<NodeId> last(String group) {
        return Optional.ofNullable(byGroup.get(group));
    }

    /** The group that served last, if any has. */
    public Optional<String> lastGroup() {
        return last().map(groupOf);
    }

    /** Records that {@code node} served, under its group. */
    public void served(NodeId node) {
        byGroup.put(groupOf.apply(node), node);
        last.set(node);
    }

    /**
     * The nodes of one group, with the node that served last in it first, and the rest in their declared order.
     *
     * @param declared the nodes of one group
     */
    public List<NodeHandle> dialOrder(List<NodeHandle> declared) {
        if (declared.isEmpty()) {
            return List.of();
        }
        NodeId first = byGroup.get(groupOf.apply(declared.getFirst().id()));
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
     * The failure for two nodes of one store group that both serve: a split store, or nodes that do not share one.
     * Nothing is sent to either.
     */
    public static BrokerException twoServing(NodeId first, NodeId second, String group) {
        return new BrokerException(
                Status.FAILED_PRECONDITION,
                ErrorInfo.of(ErrorReasons.PRECONDITION_FAILED),
                Dispatch.NOT_SENT,
                null,
                "Nodes " + first + " and " + second + " of group " + group + " both serve, but a store group has one"
                        + " serving node: only one node holds the store lock. List together in activemq.store_groups"
                        + " only the nodes that share one store.");
    }
}
