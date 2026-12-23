package io.github.sudoitir.openbroker.kafka.admin;

import static io.github.sudoitir.openbroker.model.Verb.BROWSE;
import static io.github.sudoitir.openbroker.model.Verb.COPY_MESSAGES;
import static io.github.sudoitir.openbroker.model.Verb.CREATE;
import static io.github.sudoitir.openbroker.model.Verb.DELETE;
import static io.github.sudoitir.openbroker.model.Verb.ELECT_LEADER;
import static io.github.sudoitir.openbroker.model.Verb.GET;
import static io.github.sudoitir.openbroker.model.Verb.LIST;
import static io.github.sudoitir.openbroker.model.Verb.PURGE;
import static io.github.sudoitir.openbroker.model.Verb.REASSIGN;
import static io.github.sudoitir.openbroker.model.Verb.RESOLVE;
import static io.github.sudoitir.openbroker.model.Verb.SEEK;
import static io.github.sudoitir.openbroker.model.Verb.SEND;
import static io.github.sudoitir.openbroker.model.Verb.TRUNCATE;
import static io.github.sudoitir.openbroker.model.Verb.UPDATE;

import io.github.sudoitir.openbroker.model.AttributeSchema;
import io.github.sudoitir.openbroker.model.AttributeSpec;
import io.github.sudoitir.openbroker.model.Instrument;
import io.github.sudoitir.openbroker.model.Kind;
import io.github.sudoitir.openbroker.model.KindId;
import io.github.sudoitir.openbroker.model.KindLabel;
import io.github.sudoitir.openbroker.model.MetricKeys;
import io.github.sudoitir.openbroker.model.ResourceClass;
import io.github.sudoitir.openbroker.model.StandardAttributes;
import io.github.sudoitir.openbroker.model.Verb;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Set;

/** The kinds the Kafka driver defines, their native attributes and the shape of their ids. */
public final class KafkaKinds {

    /** A topic: a destination. Its id is {@code [topic]}. */
    public static final KindId TOPIC = KindId.of("kafka.topic");
    /** A partition of a topic. Its id is {@code [topic, partition]}. */
    public static final KindId PARTITION = KindId.of("kafka.partition");
    /** A group of any type, consumer, classic, share or streams. Its id is {@code [group]}. */
    public static final KindId GROUP = KindId.of("kafka.group");
    /** A consumer group on a topic. Its id is {@code [group, topic]}. */
    public static final KindId GROUP_TOPIC = KindId.of("kafka.group-topic");
    /** A share group on a topic. Its id is {@code [group, topic]}. */
    public static final KindId SHARE_GROUP_TOPIC = KindId.of("kafka.share-group-topic");
    /**
     * An ACL: an access rule. Its id is {@code [principal, host, operation, permission, resource type,
     * pattern type, resource name]}.
     */
    public static final KindId ACL = KindId.of("kafka.acl");
    /** A transactional id. Its id is {@code [transactional id]}. */
    public static final KindId TRANSACTIONAL_ID = KindId.of("kafka.transactional-id");

    /**
     * A transaction the coordinator no longer tracks, left open on a partition and holding its last
     * stable offset back. Its id is {@code [topic, partition, producerId]}.
     */
    public static final KindId HANGING_TRANSACTION = KindId.of("kafka.hanging-transaction");

    /**
     * The configuration of a broker, or of every broker at once. Its id is {@code [broker id]}, or {@code [*]} for
     * the cluster-wide default.
     */
    public static final KindId BROKER_CONFIG = KindId.of("kafka.broker-config");

    // Native attributes, namespaced.

    public static final String PARTITIONS = "kafka.partitions";
    public static final String REPLICATION_FACTOR = "kafka.replication_factor";
    public static final String TOPIC_ID = "kafka.topic_id";
    public static final String INTERNAL = "kafka.internal";
    /**
     * Where each partition of a topic ends, by partition number, records of open transactions included; -1 for a
     * partition that cannot say it now: it has no leader, a replica is not in sync, or it did not answer. It costs a request to every broker, so it is read only when a query names it.
     */
    public static final String LOG_ENDS = "kafka.log_ends";
    /** A topic setting, such as {@code kafka.config.retention.ms}. An empty value on update removes the override. */
    public static final String CONFIG_PREFIX = "kafka.config.";

    /**
     * The settings of a broker configuration that only a restart changes, comma-separated, such as {@code
     * log.dirs}. Absent on the cluster-wide default.
     */
    public static final String CONFIG_READ_ONLY = "kafka.config_read_only";
    /**
     * Where each overridden setting of a broker configuration comes from, as comma-separated {@code name=source}:
     * {@code node} (set for this broker), {@code cluster} (the cluster-wide default) or {@code static}
     * ({@code server.properties}). A setting at its built-in default is not listed.
     */
    public static final String CONFIG_SOURCES = "kafka.config_sources";

    public static final String LEADER = "kafka.leader";
    public static final String REPLICAS = "kafka.replicas";
    public static final String IN_SYNC_REPLICAS = "kafka.isr";
    /** The eligible leader replicas (KIP-966), present only where the cluster keeps them. */
    public static final String ELIGIBLE_LEADER_REPLICAS = "kafka.elr";

    public static final String LAST_KNOWN_ELIGIBLE_LEADER_REPLICAS = "kafka.last_known_elr";
    public static final String LOG_START_OFFSET = "kafka.log_start_offset";
    public static final String LOG_END_OFFSET = "kafka.log_end_offset";
    /** The leader replica's bytes on its broker, not a record count and not remote storage. */
    public static final String SIZE_BYTES = "kafka.size_bytes";
    /** One replica's bytes on its broker, from that broker's log directory. Excludes remote storage. */
    public static final String REPLICA_SIZE_BYTES = "kafka.replica_size_bytes";
    /** One replica's offset lag, as that broker reports it. */
    public static final String OFFSET_LAG = "kafka.offset_lag";
    /** True when the replica is a future log that has not replaced the current one. */
    public static final String FUTURE_REPLICA = "kafka.future_replica";
    /** Brokers that did not answer {@code describeLogDirs}, each with the error. Empty when all answered. */
    public static final String LOG_DIRS_UNAVAILABLE = "kafka.log_dirs_unavailable";
    /** The permission that would answer {@code describeLogDirs}, set when every broker refused it for authorization. */
    public static final String LOG_DIRS_PERMISSION = "kafka.log_dirs_permission";
    /** Why a topic's settings were not read: the cluster refused {@code describeConfigs}. Absent when they were read. */
    public static final String CONFIGS_UNAVAILABLE = "kafka.configs_unavailable";
    /** The permission that would answer {@code describeConfigs} for the topic, set with the refusal. */
    public static final String CONFIGS_PERMISSION = "kafka.configs_permission";
    /** The first offset the leader serves from its own disk. Present when the cluster can say. */
    public static final String LOCAL_LOG_START_OFFSET = "kafka.local_log_start_offset";
    /** The highest offset stored in remote storage. Absent when the topic is not tiered. */
    public static final String TIERED_OFFSET = "kafka.tiered_offset";
    /** Why {@link #TIERED_OFFSET} is absent, such as {@code not tiered}. Never a stand-in number. */
    public static final String TIERED_OFFSET_REASON = "kafka.tiered_offset_reason";
    /** The in-progress reassignment, when one is listed. Its text is the etag's reassignment id. */
    public static final String REASSIGNMENT = "kafka.reassignment";
    /** Why {@link #REASSIGNMENT} is absent: the account may not list reassignments. The refusal's message. */
    public static final String REASSIGNMENT_UNAVAILABLE = "kafka.reassignment_unavailable";
    /** The permission that would answer {@code listPartitionReassignments}. */
    public static final String REASSIGNMENT_PERMISSION = "kafka.reassignment_permission";
    /** Throttle overrides that were already set, keyed by {@code broker.<id>.<config>} or {@code topic.<config>}. */
    public static final String THROTTLE_PREVIOUS = "kafka.throttle_previous";
    /** Throttle keys this call created. A key that already had an override is not here. */
    public static final String THROTTLE_ADDED = "kafka.throttle_added";
    /** The throttle a reassignment preview would apply, in bytes per second. */
    public static final String REPLICATION_THROTTLE = "kafka.replication_throttle_bytes_per_second";

    public static final String GROUP_TYPE = "kafka.group_type";
    public static final String GROUP_STATE = "kafka.group_state";
    public static final String GROUP_EPOCH = "kafka.group_epoch";
    public static final String MEMBERS = "kafka.members";

    /** What a preview of a subscription's reset adds that is not an attribute: a note for the operator. */
    public static final String NOTE = "kafka.note";

    /**
     * A group that has committed offsets on a topic a delete would remove, followed by the group's name. Kafka deletes
     * those offsets with the topic, once the metadata update reaches the group coordinator.
     */
    public static final String OFFSETS_DELETED = "kafka.offsets_deleted.";

    /**
     * How many groups the preview of a topic's deletion or truncation could not read before its deadline, so that more
     * groups than those it names may be affected. Absent when every group was read.
     */
    public static final String GROUPS_UNREAD = "kafka.groups_unread";

    public static final String COORDINATOR = "kafka.coordinator";
    public static final String ASSIGNOR = "kafka.assignor";
    /**
     * The topics a group's members read now, a sorted list of names, on groups this driver does not manage too: those of
     * a Kafka Streams application are no subscriptions here. Absent when the group reads none.
     */
    public static final String GROUP_TOPICS = "kafka.group_topics";

    /** Why a group's offsets cannot be changed through this driver; absent when they can. */
    public static final String READ_ONLY_REASON = "kafka.read_only_reason";
    /** The protocol type of a group whose members are not consumers, such as `connect`; absent for a consumer group. */
    public static final String PROTOCOL_TYPE = "kafka.protocol_type";

    /** A subscription's committed offsets (a consumer group) or start offsets (a share group), by partition. */
    public static final String OFFSETS = "kafka.offsets";
    /** The partitions whose lag is not known, with why. */
    public static final String LAG_UNAVAILABLE = "kafka.lag_unavailable";

    public static final String PRINCIPAL = "kafka.principal";
    public static final String HOST = "kafka.host";
    public static final String OPERATION = "kafka.operation";
    public static final String PERMISSION = "kafka.permission";
    public static final String RESOURCE_TYPE = "kafka.resource_type";
    public static final String PATTERN_TYPE = "kafka.pattern_type";
    public static final String RESOURCE_NAME = "kafka.resource_name";

    public static final String HANGING_TOPIC = "kafka.hanging_topic";
    public static final String HANGING_PARTITION = "kafka.hanging_partition";
    public static final String COORDINATOR_EPOCH = "kafka.coordinator_epoch";
    public static final String TRANSACTION_START_OFFSET = "kafka.transaction_start_offset";
    public static final String RECORDS_HELD_BACK = "kafka.records_held_back";
    public static final String HANGING_AGE_MS = "kafka.hanging_age_ms";
    public static final String PRODUCER_ID = "kafka.producer_id";
    public static final String PRODUCER_EPOCH = "kafka.producer_epoch";
    public static final String TRANSACTION_STATE = "kafka.transaction_state";
    public static final String TRANSACTION_TIMEOUT_MS = "kafka.transaction_timeout_ms";
    public static final String TRANSACTION_START = "kafka.transaction_start";
    public static final String TRANSACTION_PARTITIONS = "kafka.transaction_partitions";

    /** The condition that says a backlog is an estimate, and why. */
    public static final String BACKLOG_ESTIMATE = "kafka.backlog_estimate";

    private static final String MESSAGE = "{message}";

    private KafkaKinds() {}

    /** The kinds every Kafka cluster has. The share-group kind is added where the cluster runs share groups. */
    static List<Kind> base() {
        List<Kind> kinds = new ArrayList<>();
        kinds.add(kind(
                TOPIC,
                KindLabel.of("Topic", "Topics"),
                ResourceClass.DESTINATION,
                Set.of(LIST, GET, CREATE, UPDATE, DELETE, TRUNCATE, BROWSE, SEND, COPY_MESSAGES),
                Optional.empty(),
                List.of(
                        AttributeSpec.config(PARTITIONS, true, false),
                        AttributeSpec.config(REPLICATION_FACTOR, false, true),
                        AttributeSpec.config(CONFIG_PREFIX + "cleanup.policy", true, false),
                        AttributeSpec.config(CONFIG_PREFIX + "retention.ms", true, false),
                        AttributeSpec.config(CONFIG_PREFIX + "retention.bytes", true, false),
                        AttributeSpec.config(CONFIG_PREFIX + "max.message.bytes", true, false),
                        AttributeSpec.config(CONFIG_PREFIX + "min.insync.replicas", true, false),
                        AttributeSpec.status(TOPIC_ID),
                        AttributeSpec.status(LOG_ENDS),
                        AttributeSpec.status(INTERNAL),
                        AttributeSpec.status(CONFIGS_UNAVAILABLE),
                        AttributeSpec.status(CONFIGS_PERMISSION))));
        kinds.add(kind(
                BROKER_CONFIG,
                KindLabel.of("Broker configuration", "Broker configurations"),
                ResourceClass.CONFIGURATION,
                Set.of(LIST, GET, UPDATE),
                Optional.empty(),
                List.of(
                        AttributeSpec.config(CONFIG_PREFIX + "message.max.bytes", true, false),
                        AttributeSpec.config(CONFIG_PREFIX + "log.cleaner.threads", true, false),
                        AttributeSpec.config(CONFIG_PREFIX + "log.retention.ms", true, false),
                        AttributeSpec.config(CONFIG_PREFIX + "num.io.threads", true, false),
                        AttributeSpec.config(CONFIG_PREFIX + "num.network.threads", true, false),
                        AttributeSpec.status(CONFIG_READ_ONLY),
                        AttributeSpec.status(CONFIG_SOURCES))));
        kinds.add(kind(
                PARTITION,
                KindLabel.of("Partition", "Partitions"),
                ResourceClass.PARTITION,
                Set.of(LIST, GET, TRUNCATE, BROWSE, COPY_MESSAGES, REASSIGN, ELECT_LEADER),
                Optional.of(TOPIC),
                List.of(
                        AttributeSpec.status(LEADER),
                        AttributeSpec.status(REPLICAS),
                        AttributeSpec.status(IN_SYNC_REPLICAS),
                        AttributeSpec.status(ELIGIBLE_LEADER_REPLICAS),
                        AttributeSpec.status(LAST_KNOWN_ELIGIBLE_LEADER_REPLICAS),
                        AttributeSpec.metric(LOG_START_OFFSET, Instrument.GAUGE, "{offset}"),
                        AttributeSpec.metric(LOG_END_OFFSET, Instrument.GAUGE, "{offset}"),
                        AttributeSpec.metric(SIZE_BYTES, Instrument.GAUGE, "By"),
                        AttributeSpec.status(REPLICA_SIZE_BYTES),
                        AttributeSpec.status(OFFSET_LAG),
                        AttributeSpec.status(FUTURE_REPLICA),
                        AttributeSpec.status(LOG_DIRS_UNAVAILABLE),
                        AttributeSpec.status(LOG_DIRS_PERMISSION),
                        AttributeSpec.status(LOCAL_LOG_START_OFFSET),
                        AttributeSpec.status(TIERED_OFFSET),
                        AttributeSpec.status(TIERED_OFFSET_REASON),
                        AttributeSpec.status(REASSIGNMENT),
                        AttributeSpec.status(REASSIGNMENT_UNAVAILABLE),
                        AttributeSpec.status(REASSIGNMENT_PERMISSION),
                        AttributeSpec.status(THROTTLE_PREVIOUS),
                        AttributeSpec.status(THROTTLE_ADDED),
                        AttributeSpec.status(REPLICATION_THROTTLE))));
        kinds.add(kind(
                GROUP,
                KindLabel.of("Group", "Groups"),
                ResourceClass.CONSUMER_GROUP,
                Set.of(LIST, GET, DELETE),
                Optional.empty(),
                List.of(
                        AttributeSpec.status(GROUP_TYPE),
                        AttributeSpec.status(GROUP_STATE),
                        AttributeSpec.status(GROUP_EPOCH),
                        AttributeSpec.status(MEMBERS),
                        AttributeSpec.status(StandardAttributes.DEAD_LETTER.name()),
                        AttributeSpec.status(COORDINATOR),
                        AttributeSpec.status(ASSIGNOR),
                        AttributeSpec.status(GROUP_TOPICS),
                        AttributeSpec.status(READ_ONLY_REASON),
                        AttributeSpec.status(PROTOCOL_TYPE))));
        kinds.add(kind(
                GROUP_TOPIC,
                KindLabel.of("Group on topic", "Groups on topics"),
                ResourceClass.SUBSCRIPTION,
                Set.of(LIST, GET, CREATE, DELETE, PURGE, SEEK, BROWSE, SEND),
                Optional.of(GROUP),
                subscriptionAttributes()));
        kinds.add(kind(
                ACL,
                KindLabel.of("ACL", "ACLs"),
                ResourceClass.ACCESS_RULE,
                Set.of(LIST, GET, CREATE, DELETE),
                Optional.empty(),
                List.of(
                        AttributeSpec.config(PRINCIPAL, false, true),
                        AttributeSpec.config(HOST, false, true),
                        AttributeSpec.config(OPERATION, false, true),
                        AttributeSpec.config(PERMISSION, false, true),
                        AttributeSpec.config(RESOURCE_TYPE, false, true),
                        AttributeSpec.config(PATTERN_TYPE, false, true),
                        AttributeSpec.config(RESOURCE_NAME, false, true))));
        kinds.add(kind(
                TRANSACTIONAL_ID,
                KindLabel.of("Transactional ID", "Transactional IDs"),
                ResourceClass.TRANSACTION,
                Set.of(LIST, GET, RESOLVE),
                Optional.empty(),
                List.of(
                        AttributeSpec.status(PRODUCER_ID),
                        AttributeSpec.status(PRODUCER_EPOCH),
                        AttributeSpec.status(TRANSACTION_STATE),
                        AttributeSpec.status(TRANSACTION_TIMEOUT_MS),
                        AttributeSpec.status(TRANSACTION_START),
                        AttributeSpec.status(TRANSACTION_PARTITIONS))));
        kinds.add(kind(
                HANGING_TRANSACTION,
                KindLabel.of("Hanging transaction", "Hanging transactions"),
                ResourceClass.TRANSACTION,
                Set.of(LIST, GET, RESOLVE),
                Optional.of(TOPIC),
                List.of(
                        AttributeSpec.status(HANGING_TOPIC),
                        AttributeSpec.status(HANGING_PARTITION),
                        AttributeSpec.status(PRODUCER_ID),
                        AttributeSpec.status(PRODUCER_EPOCH),
                        AttributeSpec.status(COORDINATOR_EPOCH),
                        AttributeSpec.status(TRANSACTION_START_OFFSET),
                        AttributeSpec.status(RECORDS_HELD_BACK),
                        AttributeSpec.status(HANGING_AGE_MS))));
        return kinds;
    }

    /** The share-group subscription kind, declared only where the cluster runs share groups in production. */
    static Kind shareGroupTopic() {
        return kind(
                SHARE_GROUP_TOPIC,
                KindLabel.of("Share group on topic", "Share groups on topics"),
                ResourceClass.SUBSCRIPTION,
                Set.of(LIST, GET, DELETE, PURGE, SEEK, BROWSE, SEND),
                Optional.of(GROUP),
                subscriptionAttributes());
    }

    private static List<AttributeSpec> subscriptionAttributes() {
        return List.of(
                AttributeSpec.metric(MetricKeys.BACKLOG.name(), Instrument.UP_DOWN_COUNTER, MESSAGE),
                AttributeSpec.metric(MetricKeys.ENQUEUED.name(), Instrument.COUNTER, MESSAGE),
                AttributeSpec.metric(MetricKeys.ACKNOWLEDGED.name(), Instrument.COUNTER, MESSAGE),
                AttributeSpec.metric(MetricKeys.CONSUMER_COUNT.name(), Instrument.UP_DOWN_COUNTER, "{consumer}"),
                AttributeSpec.status(OFFSETS),
                AttributeSpec.status(LAG_UNAVAILABLE),
                AttributeSpec.status(GROUP_STATE),
                AttributeSpec.status(GROUP_EPOCH));
    }

    private static Kind kind(
            KindId id,
            KindLabel label,
            ResourceClass resourceClass,
            Set<Verb> verbs,
            Optional<KindId> parent,
            List<AttributeSpec> attributes) {
        return new Kind(id, label, resourceClass, verbs, parent, new AttributeSchema(attributes), Set.of("name"));
    }
}
