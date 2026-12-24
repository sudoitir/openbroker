package io.github.sudoitir.openbroker.rabbitmq.messaging;

import io.github.sudoitir.openbroker.BrokerException;
import io.github.sudoitir.openbroker.Deadline;
import io.github.sudoitir.openbroker.model.ResourceId;
import io.github.sudoitir.openbroker.rabbitmq.admin.RabbitMqCluster;
import java.util.Map;
import java.util.Optional;
import tools.jackson.databind.JsonNode;

/**
 * The member of a quorum queue that leads it now, as the members themselves say. The queue's own page is no witness: up
 * to 3.13 it gives the state twice, and the later one is a sample.
 *
 * @param node where the leader is
 * @param term the election it won: every new leader has a higher one, also when it is the same member again
 * @param logged the last entry of its log
 * @param applied the last entry that its counts include
 */
record QueueLeader(String node, long term, long logged, long applied) {

    /** Asks for the leader of one queue; empty when there is none, or when nobody can say. */
    @FunctionalInterface
    interface Question {
        Optional<QueueLeader> now();
    }

    static Question of(RabbitMqCluster cluster, ResourceId queue, Deadline deadline, String operation) {
        String path = "/api/queues/quorum/"
                + RabbitMqMessages.segment(queue.path().segments().getFirst()) + "/"
                + RabbitMqMessages.segment(queue.name()) + "/status";
        return () -> {
            try {
                return in(cluster.management()
                        .get(path, Map.of(), deadline, operation)
                        .body());
            } catch (BrokerException _) {
                // Without an answer nothing is proven, which the caller has to live with.
                return Optional.empty();
            }
        };
    }

    /** The leader among {@code members}. A member that was cut off can still take itself for one, in an older term. */
    static Optional<QueueLeader> in(JsonNode members) {
        QueueLeader leader = null;
        for (JsonNode member : members) {
            JsonNode term = member.path("Term");
            JsonNode logged = member.path("Last Log Index");
            JsonNode applied = member.path("Last Applied");
            if ("leader".equals(member.path("Raft State").asString(""))
                    && term.isNumber()
                    && logged.isNumber()
                    && applied.isNumber()
                    && (leader == null || term.asLong() > leader.term())) {
                leader = new QueueLeader(
                        member.path("Node Name").asString(""), term.asLong(), logged.asLong(), applied.asLong());
            }
        }
        return Optional.ofNullable(leader);
    }

    boolean leadsStill(QueueLeader later) {
        return node.equals(later.node) && term == later.term;
    }
}
