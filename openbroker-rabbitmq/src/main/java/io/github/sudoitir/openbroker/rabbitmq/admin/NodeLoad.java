package io.github.sudoitir.openbroker.rabbitmq.admin;

import io.github.sudoitir.openbroker.model.AttributeKey;
import io.github.sudoitir.openbroker.model.Attributes;
import io.github.sudoitir.openbroker.model.MetricKeys;
import io.github.sudoitir.openbroker.model.MetricValue;
import tools.jackson.databind.JsonNode;

/**
 * The load a node reports in {@code /api/nodes}, as the SDK's node measures. A field the node does not
 * send, or sends as something other than a non-negative number, leaves its measure absent: the SDK never
 * reports a zero it did not read.
 */
final class NodeLoad {

    private static final double MILLISECONDS_PER_SECOND = 1000.0;

    private NodeLoad() {}

    static void put(Attributes.Builder attributes, JsonNode node) {
        put(attributes, MetricKeys.NODE_MEMORY_USED, node, "mem_used", 1);
        put(attributes, MetricKeys.NODE_MEMORY_LIMIT, node, "mem_limit", 1);
        put(attributes, MetricKeys.NODE_DISK_FREE, node, "disk_free", 1);
        put(attributes, MetricKeys.NODE_DISK_FREE_LIMIT, node, "disk_free_limit", 1);
        put(attributes, MetricKeys.NODE_FILE_DESCRIPTORS_USED, node, "fd_used", 1);
        put(attributes, MetricKeys.NODE_FILE_DESCRIPTORS_LIMIT, node, "fd_total", 1);
        put(attributes, MetricKeys.NODE_UPTIME, node, "uptime", MILLISECONDS_PER_SECOND);
    }

    private static void put(
            Attributes.Builder attributes, AttributeKey<MetricValue> key, JsonNode node, String field, double divisor) {
        JsonNode value = node.path(field);
        if (value.isNumber() && value.asDouble() >= 0) {
            attributes.put(key, MetricValue.exact(value.asDouble() / divisor));
        }
    }
}
