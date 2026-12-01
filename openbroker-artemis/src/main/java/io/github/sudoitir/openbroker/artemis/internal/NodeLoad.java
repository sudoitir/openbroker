package io.github.sudoitir.openbroker.artemis.internal;

import io.github.sudoitir.openbroker.BrokerException;
import io.github.sudoitir.openbroker.Deadline;
import io.github.sudoitir.openbroker.Status;
import io.github.sudoitir.openbroker.artemis.JolokiaResponse;
import io.github.sudoitir.openbroker.model.AttributeKey;
import io.github.sudoitir.openbroker.model.Attributes;
import io.github.sudoitir.openbroker.model.MetricKeys;
import io.github.sudoitir.openbroker.model.MetricValue;
import tools.jackson.databind.JsonNode;

/**
 * The load a started broker reports, as the SDK's node measures: the memory its addresses hold against the
 * global limit, the disk store in use against its limit, connections and uptime.
 *
 * <p>These attributes are read apart from the HA attributes, and only from a started broker. Several of them
 * are refused by a broker that is not started, and the HA read must still describe such a node. A refusal or
 * a failure here leaves the measures absent, so the node is described without them. A call that was cancelled,
 * or whose deadline passed, is not such a failure and is rethrown.
 *
 * <p>The attributes are read in one request, so a broker that refuses one of them reports none of them.
 */
final class NodeLoad {

    /** The broker attributes this read asks for. */
    static final String[] ATTRIBUTES = {
        "AddressMemoryUsage", "GlobalMaxSize", "DiskStoreUsage", "MaxDiskUsage", "ConnectionCount", "UptimeMillis"
    };

    private static final double MILLISECONDS_PER_SECOND = 1000.0;
    private static final double PERCENT = 100.0;

    private NodeLoad() {}

    static void read(JolokiaClient client, Deadline deadline, Attributes.Builder attributes) {
        JolokiaResponse response;
        try {
            response = client.readBrokerAttributes(deadline, ATTRIBUTES);
        } catch (BrokerException e) {
            if (e.status() == Status.CANCELLED || e.status() == Status.DEADLINE_EXCEEDED) {
                throw e;
            }
            // The HA read of this node just succeeded; load is optional, so its failure is not the node's.
            return;
        }
        if (response.ok()) {
            put(attributes, response.value());
        }
    }

    static void put(Attributes.Builder attributes, JsonNode load) {
        put(attributes, MetricKeys.NODE_MEMORY_USED, load, "AddressMemoryUsage", 1, false);
        // A global limit of -1 means none: there is nothing to report.
        put(attributes, MetricKeys.NODE_MEMORY_LIMIT, load, "GlobalMaxSize", 1, true);
        put(attributes, MetricKeys.NODE_DISK_USAGE, load, "DiskStoreUsage", 1, false);
        // The disk limit is a percentage, and -1 means the check is off.
        put(attributes, MetricKeys.NODE_DISK_USAGE_LIMIT, load, "MaxDiskUsage", PERCENT, true);
        put(attributes, MetricKeys.NODE_CONNECTION_COUNT, load, "ConnectionCount", 1, false);
        put(attributes, MetricKeys.NODE_UPTIME, load, "UptimeMillis", MILLISECONDS_PER_SECOND, false);
    }

    private static void put(
            Attributes.Builder attributes,
            AttributeKey<MetricValue> key,
            JsonNode load,
            String name,
            double divisor,
            boolean positiveOnly) {
        JsonNode value = load == null ? null : load.get(name);
        if (value == null || !value.isNumber()) {
            return;
        }
        double number = value.asDouble();
        if (number < 0 || (positiveOnly && number == 0)) {
            return;
        }
        attributes.put(key, MetricValue.exact(number / divisor));
    }
}
