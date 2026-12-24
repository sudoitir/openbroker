package io.github.sudoitir.openbroker.rabbitmq.messaging;

import io.github.sudoitir.openbroker.rabbitmq.admin.RabbitMqCluster;
import java.util.Collections;
import java.util.List;
import java.util.OptionalLong;
import java.util.stream.Stream;
import tools.jackson.databind.JsonNode;

/** How often a quorum queue delivers a message before it drops or dead-letters it. */
final class DeliveryLimit {

    /** What RabbitMQ 4 sets where nothing else does. */
    private static final long DEFAULT = 20;

    private static final String KEY = "delivery-limit";

    private DeliveryLimit() {}

    /**
     * The limit in force on a quorum queue, or empty when it has none. What is set comes first: the limit the queue
     * reports is a sample, and can be from before a policy changed.
     *
     * <p>Before 4.0 the lowest value wins, and a negative one is not "none": the queue drops a message the first time it
     * comes back, so it is 0 here. From 4.0 a negative value yields to any other, and is "none" only alone.
     */
    static OptionalLong of(JsonNode queue, RabbitMqCluster cluster) {
        boolean four = cluster.atLeast(4, 0);
        List<Long> set = Stream.of(
                        queue.path("arguments").path("x-" + KEY),
                        queue.path("effective_policy_definition").path(KEY))
                .filter(JsonNode::isNumber)
                .map(JsonNode::asLong)
                .toList();
        if (set.isEmpty()) {
            JsonNode reported = queue.path("delivery_limit");
            if (reported.isNumber() && reported.asLong() >= 0) {
                return OptionalLong.of(reported.asLong());
            }
            return four ? OptionalLong.of(DEFAULT) : OptionalLong.empty();
        }
        if (four) {
            return set.stream().mapToLong(Long::longValue).filter(v -> v >= 0).min();
        }
        return OptionalLong.of(Math.max(0, Collections.min(set)));
    }
}
