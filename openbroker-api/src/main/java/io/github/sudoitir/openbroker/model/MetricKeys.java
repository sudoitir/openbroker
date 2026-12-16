package io.github.sudoitir.openbroker.model;

/**
 * The standard metric attribute keys, in OpenTelemetry style. OpenTelemetry defines no backlog
 * metric, so the keys sit under the SDK's own prefix. Units are UCUM.
 */
public final class MetricKeys {

    /** Messages waiting to be delivered. UpDownCounter, {@code {message}}. */
    public static final AttributeKey<MetricValue> BACKLOG = key("openbroker.backlog");
    /** Bytes waiting to be delivered. UpDownCounter, {@code By}. */
    public static final AttributeKey<MetricValue> BACKLOG_SIZE = key("openbroker.backlog.size");
    /** Age of the oldest waiting message. Gauge, {@code s}. */
    public static final AttributeKey<MetricValue> BACKLOG_AGE = key("openbroker.backlog.age");
    /** Messages delivered and not yet settled. UpDownCounter, {@code {message}}. */
    public static final AttributeKey<MetricValue> IN_FLIGHT = key("openbroker.in_flight");
    /** Messages held for delivery later. UpDownCounter, {@code {message}}. */
    public static final AttributeKey<MetricValue> SCHEDULED = key("openbroker.scheduled");
    /** Messages ever added. Counter, {@code {message}}. */
    public static final AttributeKey<MetricValue> ENQUEUED = key("openbroker.enqueued");
    /** Messages ever acknowledged. Counter, {@code {message}}. */
    public static final AttributeKey<MetricValue> ACKNOWLEDGED = key("openbroker.acknowledged");
    /** Messages ever expired. Counter, {@code {message}}. */
    public static final AttributeKey<MetricValue> EXPIRED = key("openbroker.expired");
    /** Consumers attached. UpDownCounter, {@code {consumer}}. */
    public static final AttributeKey<MetricValue> CONSUMER_COUNT = key("openbroker.consumer.count");

    /** Subscriptions attached to a destination. UpDownCounter, {@code {subscription}}. */
    public static final AttributeKey<MetricValue> SUBSCRIPTION_COUNT = key("openbroker.subscription.count");
    /** Producers attached. UpDownCounter, {@code {producer}}. */
    public static final AttributeKey<MetricValue> PRODUCER_COUNT = key("openbroker.producer.count");
    /** Channels open on a connection. UpDownCounter, {@code {channel}}. */
    public static final AttributeKey<MetricValue> CHANNEL_COUNT = key("openbroker.channel.count");
    /** Messages ever delivered to a consumer. Counter, {@code {message}}. */
    public static final AttributeKey<MetricValue> DELIVERED = key("openbroker.delivered");
    /** Messages ever sent by a producer. Counter, {@code {message}}. */
    public static final AttributeKey<MetricValue> SENT = key("openbroker.sent");

    /**
     * Memory a node holds against the limit at which it starts to slow, page or block publishers, in bytes.
     * What counts is the system's own flow-control measure, not the process size. Gauge, {@code By}.
     */
    public static final AttributeKey<MetricValue> NODE_MEMORY_USED = key("openbroker.node.memory.used");
    /** The memory a node may hold before it slows, pages or blocks publishers. Gauge, {@code By}. */
    public static final AttributeKey<MetricValue> NODE_MEMORY_LIMIT = key("openbroker.node.memory.limit");
    /**
     * Bytes a node's message store holds against the quota at which it blocks or refuses persistent publishers, as
     * opposed to how full the disk under it is. Gauge, {@code By}.
     */
    public static final AttributeKey<MetricValue> NODE_STORE_USED = key("openbroker.node.store.used");
    /** The quota a node's message store may hold before it blocks or refuses persistent publishers. Gauge, {@code By}. */
    public static final AttributeKey<MetricValue> NODE_STORE_LIMIT = key("openbroker.node.store.limit");
    /** Disk space a node's data directory has free. Gauge, {@code By}. */
    public static final AttributeKey<MetricValue> NODE_DISK_FREE = key("openbroker.node.disk.free");
    /** The free disk space below which a node slows publishers. Gauge, {@code By}. */
    public static final AttributeKey<MetricValue> NODE_DISK_FREE_LIMIT = key("openbroker.node.disk.free_limit");
    /** The fraction of a node's disk in use, from 0 to 1. Gauge, {@code 1}. */
    public static final AttributeKey<MetricValue> NODE_DISK_USAGE = key("openbroker.node.disk.usage");
    /** The fraction of disk in use above which a node slows publishers, from 0 to 1. Gauge, {@code 1}. */
    public static final AttributeKey<MetricValue> NODE_DISK_USAGE_LIMIT = key("openbroker.node.disk.usage_limit");
    /** File descriptors a node has open. UpDownCounter, {@code {file_descriptor}}. */
    public static final AttributeKey<MetricValue> NODE_FILE_DESCRIPTORS_USED =
            key("openbroker.node.file_descriptors.used");
    /** File descriptors a node may open. Gauge, {@code {file_descriptor}}. */
    public static final AttributeKey<MetricValue> NODE_FILE_DESCRIPTORS_LIMIT =
            key("openbroker.node.file_descriptors.limit");
    /** Client connections open to a node. UpDownCounter, {@code {connection}}. */
    public static final AttributeKey<MetricValue> NODE_CONNECTION_COUNT = key("openbroker.node.connection.count");
    /** How long a node has been running. Gauge, {@code s}. */
    public static final AttributeKey<MetricValue> NODE_UPTIME = key("openbroker.node.uptime");

    private MetricKeys() {}

    private static AttributeKey<MetricValue> key(String name) {
        return AttributeKey.of(name, MetricValue.class);
    }
}
