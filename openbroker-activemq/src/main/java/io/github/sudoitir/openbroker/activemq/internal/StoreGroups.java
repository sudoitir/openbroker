package io.github.sudoitir.openbroker.activemq.internal;

import io.github.sudoitir.openbroker.ClusterSpec;
import io.github.sudoitir.openbroker.NodeId;
import io.github.sudoitir.openbroker.NodeSpec;
import io.github.sudoitir.openbroker.activemq.ActiveMqOptions;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

/**
 * The store groups a connection declares with {@link ActiveMqOptions#STORE_GROUPS}: which declared nodes share one
 * message store. Groups are separated by {@code ;} and the nodes of a group by {@code ,}; whitespace and empty
 * groups are ignored, and a node in no group is its own group.
 */
public final class StoreGroups {

    private StoreGroups() {}

    /**
     * The declared groups of {@code spec}, each the ids of its nodes in the order the nodes are declared. Every
     * declared node is in exactly one group; the groups are in the order of their first node.
     *
     * @throws io.github.sudoitir.openbroker.BrokerException {@code INVALID_ARGUMENT}, request not sent, when the
     *     option names a node the connection does not declare, or puts a node in two groups
     */
    public static List<List<NodeId>> of(ClusterSpec spec) {
        List<NodeId> declared = spec.nodes().stream().map(NodeSpec::id).toList();
        Set<NodeId> known = new HashSet<>(declared);
        Set<NodeId> grouped = new HashSet<>();
        List<Set<NodeId>> named = new ArrayList<>();
        for (String group : spec.option(ActiveMqOptions.STORE_GROUPS, "").split(";")) {
            Set<NodeId> members = new LinkedHashSet<>();
            for (String id : group.split(",")) {
                String trimmed = id.strip();
                if (trimmed.isEmpty()) {
                    continue;
                }
                NodeId node = NodeId.of(trimmed);
                if (!known.contains(node)) {
                    throw Refusals.invalid(ActiveMqOptions.STORE_GROUPS + " names node " + node
                            + ", which this connection does not declare.");
                }
                if (!grouped.add(node)) {
                    throw Refusals.invalid(ActiveMqOptions.STORE_GROUPS + " puts node " + node
                            + " in two groups; a node shares at most one store.");
                }
                members.add(node);
            }
            if (!members.isEmpty()) {
                named.add(members);
            }
        }
        List<List<NodeId>> out = new ArrayList<>();
        Set<NodeId> placed = new HashSet<>();
        for (NodeId node : declared) {
            if (placed.contains(node)) {
                continue;
            }
            Set<NodeId> members =
                    named.stream().filter(g -> g.contains(node)).findFirst().orElse(Set.of(node));
            List<NodeId> inOrder = declared.stream().filter(members::contains).toList();
            placed.addAll(inOrder);
            out.add(inOrder);
        }
        return out;
    }

    /** The id of a group: its one node's id, or its nodes' ids in declared order joined with {@code +}. */
    public static String id(List<NodeId> group) {
        return String.join("+", group.stream().map(NodeId::value).toList());
    }
}
