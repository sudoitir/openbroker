package io.github.sudoitir.openbroker.kafka.admin;

import io.github.sudoitir.openbroker.BrokerException;
import io.github.sudoitir.openbroker.Deadline;
import io.github.sudoitir.openbroker.access.Access;
import io.github.sudoitir.openbroker.access.AccessSnapshot;
import io.github.sudoitir.openbroker.access.Assessment;
import io.github.sudoitir.openbroker.access.Capability;
import io.github.sudoitir.openbroker.kafka.KafkaOptions;
import io.github.sudoitir.openbroker.kafka.connect.ConnectCatalog;
import io.github.sudoitir.openbroker.kafka.quota.ClientQuotas;
import io.github.sudoitir.openbroker.kafka.schema.SchemaCatalog;
import io.github.sudoitir.openbroker.model.ResourceId;
import io.github.sudoitir.openbroker.support.Deadlines;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;
import org.apache.kafka.clients.admin.DescribeClusterOptions;

/**
 * What the account may do, without ever changing the cluster. A read is tried; a write is never
 * tried to find out, so management writes, browsing, sending and receiving are unknown until a
 * real call settles them, because Kafka authorizes each against a topic or group.
 */
public final class KafkaAccess implements Access {

    /** The cluster runs in KRaft mode, so its controller quorum can be described. */
    public static final Capability QUORUM = new Capability("kafka.quorum");

    public static final Capability CONSUMER_PROTOCOL_GROUPS = new Capability("kafka.consumer-protocol-groups");
    public static final Capability SHARE_GROUPS = new Capability("kafka.share-groups");
    public static final Capability STREAMS_GROUPS = new Capability("kafka.streams-groups");
    public static final Capability FENCED_BROKERS = new Capability("kafka.fenced-brokers");
    public static final Capability ELIGIBLE_LEADERS = new Capability("kafka.eligible-leaders");

    /** The cluster lists transactions and the producers in them (KIP-664), which Kafka 3.0 added. */
    public static final Capability TRANSACTION_LISTING = new Capability("kafka.transaction-listing");

    /**
     * Earliest-local and latest-tiered offsets, which Kafka 3.9 added. Probed once per connection; a broker that
     * rejects the spec is unavailable, with its reason, and is not asked again.
     */
    public static final Capability TIERED_OFFSETS = new Capability("kafka.tiered-offsets");

    /** Preferred leader election. Unavailable, with the broker's reason, when the broker rejects the call. */
    public static final Capability PREFERRED_ELECTION = new Capability("kafka.preferred-election");

    /** Partition reassignment. Unavailable, with the broker's reason, when the broker rejects the call. */
    public static final Capability REASSIGNMENT = new Capability("kafka.reassignment");

    /** A dynamic broker setting can be changed (IncrementalAlterConfigs, Kafka 2.3). */
    public static final Capability BROKER_CONFIG_WRITE = new Capability("kafka.broker-config-write");

    /** A group's committed offsets for a topic can be deleted (OffsetDelete, Kafka 2.4). */
    public static final Capability GROUP_OFFSET_DELETE = new Capability("kafka.group-offset-delete");

    /** Members can be removed from a classic group (LeaveGroup with member ids, Kafka 2.4). */
    public static final Capability GROUP_MEMBER_REMOVAL = new Capability("kafka.group-member-removal");

    /**
     * Committing a consumer's offsets inside a producer's transaction, fenced by the group's generation (KIP-447,
     * Kafka 2.5). Without it a transacted receiver or processor cannot be offered.
     */
    public static final Capability TRANSACTED_OFFSETS = new Capability("kafka.transacted-offsets");

    /** The account may read the access rules, the controller quorum and the log directories (Describe). */
    public static final Capability DESCRIBE_CLUSTER = new Capability("kafka.describe-cluster");

    /** The account may read broker settings and client quotas (DescribeConfigs on the cluster). */
    public static final Capability DESCRIBE_CLUSTER_CONFIGS = new Capability("kafka.describe-cluster-configs");

    /** The account may change broker settings and client quotas (AlterConfigs on the cluster). */
    public static final Capability ALTER_CLUSTER_CONFIGS = new Capability("kafka.alter-cluster-configs");

    /**
     * The account may reassign partitions and elect leaders, and change access rules where {@link #AUTHORIZER} is
     * available (Alter on the cluster). Brokers without an authorizer report every right.
     */
    public static final Capability ALTER_CLUSTER = new Capability("kafka.alter-cluster");

    /**
     * The account may create a topic of any name (Create on the cluster). Unknown without that right: a rule on topic
     * names may still allow some, or all, of them.
     */
    public static final Capability CREATE_ANY_TOPIC = new Capability("kafka.create-any-topic");

    /** The brokers run an ACL authorizer. Without one, every ACL call is refused. */
    public static final Capability AUTHORIZER = new Capability("kafka.authorizer");

    private final KafkaCluster cluster;

    public KafkaAccess(KafkaCluster cluster) {
        this.cluster = cluster;
    }

    @Override
    public Assessment check(Capability capability, Optional<ResourceId> resource) {
        return probe().of(capability);
    }

    @Override
    public AccessSnapshot probe() {
        Deadline deadline = Deadlines.current(cluster.options());
        Map<Capability, Assessment> out = new LinkedHashMap<>();
        Assessment read = read(deadline);
        out.put(Capability.MANAGEMENT_READ, read);
        String settled = "Not tried: the first real call settles it.";
        if (read.status() != Assessment.Status.AVAILABLE) {
            settled = "Not assessed: management reads are not available.";
        }
        for (Capability unsettled :
                new Capability[] {Capability.MANAGEMENT_WRITE, Capability.BROWSE, Capability.SEND, Capability.RECEIVE
                }) {
            out.put(unsettled, Assessment.unknown(settled));
        }
        out.put(
                Capability.NOTIFICATIONS,
                read.status() == Assessment.Status.AVAILABLE
                        ? Assessment.available("Kafka sends no events; the watch lists the cluster every "
                                + cluster.watchInterval() + " with the read permission this account holds.")
                        : Assessment.unknown(settled));
        out.putAll(messageVerbs(settled));
        if (read.status() == Assessment.Status.AVAILABLE) {
            try {
                out.putAll(cluster.features().assessments());
            } catch (BrokerException _) {
                // A cluster that would not say what it offers leaves those capabilities out.
            }
            try {
                out.put(TIERED_OFFSETS, cluster.tieredOffsets());
            } catch (BrokerException e) {
                out.put(TIERED_OFFSETS, Assessment.unknown(e.getMessage()));
            }
            try {
                out.putAll(cluster.versionAssessments());
            } catch (BrokerException e) {
                // Without the API table the version-dependent capabilities are unknown, never assumed.
                for (ApiRequirements.Requirement requirement : ApiRequirements.ALL) {
                    out.put(
                            requirement.capability(),
                            cluster.decided(requirement.capability())
                                    .orElseGet(() -> Assessment.unknown(e.getMessage())));
                }
            }
        }
        if (read.status() == Assessment.Status.AVAILABLE) {
            out.put(AUTHORIZER, cluster.authorizer());
            out.put(ClientQuotas.CLIENT_QUOTAS, cluster.clientQuotas());
            out.putAll(ClusterRights.of(cluster, Deadlines.current(cluster.options())));
        }
        out.put(SchemaCatalog.SCHEMA_REGISTRY, registry());
        out.put(ConnectCatalog.CONNECT, connect());
        return new AccessSnapshot(out, cluster.options().clock().instant());
    }

    /**
     * What a log does with a record: a copy writes a new one, so it is tried, not refused; a move or a delete
     * would remove one, which a log cannot, so both are unavailable.
     */
    static Map<Capability, Assessment> messageVerbs(String settled) {
        Assessment appendOnly = Assessment.unavailable(KafkaMessages.LOG_IS_APPEND_ONLY, Optional.empty());
        Map<Capability, Assessment> out = new LinkedHashMap<>();
        out.put(Capability.MOVE_MESSAGES, appendOnly);
        out.put(Capability.MOVE_FIRST_MESSAGES, appendOnly);
        out.put(Capability.COPY_MESSAGES, Assessment.unknown(settled));
        out.put(Capability.DELETE_MESSAGES, appendOnly);
        return out;
    }

    /**
     * A registry is independent of what the account may do on the cluster. Named is not reached: this probe does not
     * call it, so a named registry stays unknown until a catalog call does.
     */
    private Assessment registry() {
        String kind = cluster.option(KafkaOptions.REGISTRY_KIND, KafkaOptions.REGISTRY_NONE);
        if (kind.isBlank() || KafkaOptions.REGISTRY_NONE.equals(kind)) {
            return Assessment.unavailable("No schema registry is configured on this connection", Optional.empty());
        }
        if (!KafkaOptions.REGISTRY_CONFLUENT.equals(kind)) {
            return Assessment.unavailable(
                    "This driver does not speak a registry kind of " + kind + ".", Optional.empty());
        }
        return Assessment.unknown("A schema registry is named on this connection but has not been reached.");
    }

    /**
     * A Connect cluster is independent of what the account may do on the Kafka cluster. Named is not reached: this
     * probe does not call it, so a named cluster stays unknown until the catalog's own capability does.
     */
    private Assessment connect() {
        if (cluster.option(KafkaOptions.CONNECT_URL, "").isBlank()) {
            return Assessment.unavailable("connect.url is not set on this connection.", Optional.empty());
        }
        return Assessment.unknown("A Connect cluster is named on this connection but has not been reached.");
    }

    private Assessment read(Deadline deadline) {
        try {
            cluster.call(
                    "access.probe",
                    Optional.empty(),
                    deadline,
                    (admin, await) ->
                            await.get(admin.describeCluster(new DescribeClusterOptions().timeoutMs(await.timeoutMs()))
                                    .clusterId()));
            return Assessment.available("The account can reach the cluster and list its brokers.");
        } catch (BrokerException e) {
            return switch (e.status()) {
                case PERMISSION_DENIED, UNAUTHENTICATED -> Assessment.unavailable(e.getMessage(), Optional.empty());
                default -> Assessment.unknown(e.getMessage());
            };
        }
    }
}
