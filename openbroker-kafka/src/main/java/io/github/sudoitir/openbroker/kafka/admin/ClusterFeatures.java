package io.github.sudoitir.openbroker.kafka.admin;

import io.github.sudoitir.openbroker.BrokerException;
import io.github.sudoitir.openbroker.ErrorReasons;
import io.github.sudoitir.openbroker.Status;
import io.github.sudoitir.openbroker.access.Assessment;
import io.github.sudoitir.openbroker.access.Capability;
import io.github.sudoitir.openbroker.access.Remedy;
import io.github.sudoitir.openbroker.kafka.admin.KafkaErrors.Call;
import io.github.sudoitir.openbroker.kafka.messaging.ShareFeatures;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.Supplier;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.DescribeFeaturesOptions;
import org.apache.kafka.clients.admin.DescribeMetadataQuorumOptions;
import org.apache.kafka.clients.admin.DescribeTopicsOptions;
import org.apache.kafka.clients.admin.FeatureMetadata;
import org.apache.kafka.clients.admin.FinalizedVersionRange;
import org.apache.kafka.clients.admin.ListOffsetsOptions;
import org.apache.kafka.clients.admin.ListTopicsOptions;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.admin.SupportedVersionRange;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.common.IsolationLevel;
import org.apache.kafka.common.TopicCollection;
import org.apache.kafka.common.TopicPartition;
import org.jspecify.annotations.Nullable;

/**
 * What a cluster is and what it offers, read once from the cluster: its mode (KRaft or ZooKeeper),
 * the release its software is, and the finalized level of each feature this driver depends on. A
 * broker does not report its release, but it reports the newest {@code metadata.version} its
 * software supports (Kafka 3.3 and later), and each release first supports a level of its own, so
 * the release is the newest one whose first level is not above it. A broker too old to report one
 * is named by the API versions it serves (ADR-0051): the newest {@code Produce} and {@code Fetch} versions
 * mark 2.1, {@code DescribeProducers} arrived in 2.8 and {@code ListTransactions} in 3.0.
 *
 * @param mode whether the cluster is in KRaft or ZooKeeper mode, or neither could be established
 * @param release the release, such as {@code 4.0} or {@code at least 2.1} when it is not told apart,
 *     or {@code before 2.1}
 * @param metadataLevel the newest {@code metadata.version} the software supports, when it says
 * @param unsupported what was found when the cluster is older than Kafka 2.1, else null
 * @param group the {@code group.version} (KIP-848)
 * @param streams the {@code streams.version}
 * @param eligibleLeaderReplicas the {@code eligible.leader.replicas.version} (KIP-966)
 * @param transaction the {@code transaction.version} (KIP-890)
 * @param share share groups
 */
public record ClusterFeatures(
        Mode mode,
        String release,
        OptionalInt metadataLevel,
        @Nullable String unsupported,
        Level group,
        Level streams,
        Level eligibleLeaderReplicas,
        Level transaction,
        ShareFeatures share) {

    static final String METADATA = "metadata.version";

    /** The first {@code metadata.version} that supports fenced broker listing (Kafka 4.0). */
    static final int FENCED_BROKERS_LEVEL = 22;

    /** The first {@code metadata.version} level of each release, from Kafka's {@code MetadataVersion} at 4.4.0. */
    private static final NavigableMap<Integer, String> RELEASES = new TreeMap<>(Map.ofEntries(
            Map.entry(7, "3.3"),
            Map.entry(8, "3.4"),
            Map.entry(9, "3.5"),
            Map.entry(12, "3.6"),
            Map.entry(15, "3.7"),
            Map.entry(20, "3.8"),
            Map.entry(21, "3.9"),
            Map.entry(22, "4.0"),
            Map.entry(26, "4.1"),
            Map.entry(28, "4.2"),
            Map.entry(30, "4.3"),
            Map.entry(31, "4.4")));

    private static final String AT_LEAST_30 = "at least 3.0";

    /** {@code DescribeProducers}, which Kafka 2.8 introduced. */
    private static final int DESCRIBE_PRODUCERS = 61;

    /** {@code ListTransactions}, which Kafka 3.0 introduced (KIP-664). */
    private static final int LIST_TRANSACTIONS = 66;

    private static final String BEFORE_21 = "before 2.1";

    private static final String AT_LEAST_21 = "at least 2.1";

    /** The release of a cluster that reports none and whose API keys could not be read. */
    private static final String UNKNOWN = "unknown";

    /** How the cluster keeps its metadata; unknown when the broker that would say did not answer. */
    public enum Mode {
        KRAFT("kraft", "KRaft mode"),
        ZOOKEEPER("zookeeper", "ZooKeeper mode"),
        UNKNOWN("unknown", "mode unknown (the controller did not answer)");

        private final String attribute;
        private final String text;

        Mode(String attribute, String text) {
            this.attribute = attribute;
            this.text = text;
        }

        /** The value of the node attribute {@code kafka.cluster_mode}. */
        public String attribute() {
            return attribute;
        }
    }

    /** One feature: the level the cluster finalized (0 when off or unknown) and the newest its software supports. */
    public record Level(int finalized, int supported) {

        boolean enabled() {
            return finalized >= 1;
        }

        static Level of(FeatureMetadata metadata, String feature) {
            FinalizedVersionRange finalized = metadata.finalizedFeatures().get(feature);
            SupportedVersionRange supported = metadata.supportedFeatures().get(feature);
            return new Level(
                    finalized == null ? 0 : finalized.maxVersionLevel(),
                    supported == null ? 0 : supported.maxVersion());
        }
    }

    /** What is known of a cluster that did not answer: nothing, and not that it is unsupported. */
    public static ClusterFeatures unread() {
        Level off = new Level(0, 0);
        return new ClusterFeatures(
                Mode.UNKNOWN, "unknown", OptionalInt.empty(), null, off, off, off, off, new ShareFeatures(0, 0, false));
    }

    /**
     * Reads the cluster's features. The API versions the brokers serve are read first, so that a cluster below the
     * floor is refused by name before any Admin call that the client would answer with its own exception (ADR-0051).
     */
    public static ClusterFeatures read(Admin admin, Await await, Supplier<Optional<ApiVersions.Keys>> apiKeys) {
        Optional<ApiVersions.Keys> served = apiKeys.get();
        if (served.isPresent() && !ApiRequirements.atFloor(served.get())) {
            Level off = new Level(0, 0);
            return new ClusterFeatures(
                    Mode.UNKNOWN,
                    BEFORE_21,
                    OptionalInt.empty(),
                    "it " + served(served.get(), ApiRequirements.PRODUCE, "Produce") + " and "
                            + served(served.get(), ApiRequirements.FETCH, "Fetch")
                            + ", and Kafka 2.1 is the first to serve "
                            + "Produce " + ApiRequirements.FLOOR_PRODUCE + " and Fetch " + ApiRequirements.FLOOR_FETCH,
                    off,
                    off,
                    off,
                    off,
                    new ShareFeatures(0, 0, false));
        }
        FeatureMetadata metadata =
                await.get(admin.describeFeatures(new DescribeFeaturesOptions().timeoutMs(await.timeoutMs()))
                        .featureMetadata());
        SupportedVersionRange software = metadata.supportedFeatures().get(METADATA);
        OptionalInt level = software == null ? OptionalInt.empty() : OptionalInt.of(software.maxVersion());
        Mode mode = mode(admin, await, level);
        String release = null;
        String unsupported = null;
        if (level.isPresent()) {
            release = releaseOf(level.getAsInt());
            if (release == null) {
                unsupported = "the newest " + METADATA + " it supports is level " + level.getAsInt();
            }
        } else if (served.isEmpty()) {
            // No broker answered the probe: that says nothing of the release, and a cluster is not refused on silence.
            release = UNKNOWN;
        } else {
            // A cluster below 3.3 says no metadata version; the versions it serves are the only thing that names it.
            release = byApiKeys(served.get());
        }
        return new ClusterFeatures(
                mode,
                release == null ? BEFORE_21 : release,
                level,
                unsupported,
                Level.of(metadata, "group.version"),
                Level.of(metadata, "streams.version"),
                Level.of(metadata, "eligible.leader.replicas.version"),
                Level.of(metadata, "transaction.version"),
                ShareFeatures.of(metadata));
    }

    private static String served(ApiVersions.Keys keys, int key, String name) {
        int newest = keys.newest(key);
        return newest < 0 ? "does not serve " + name : "serves " + name + " up to version " + newest;
    }

    /**
     * The release a cluster without {@code metadata.version} serves, from the API keys and versions whose arrival is a
     * protocol fact: {@code ListTransactions} in 3.0, {@code DescribeProducers} in 2.8, and the newest {@code Produce}
     * and {@code Fetch} versions of 2.1. Null when it serves none of them, which is a cluster older than 2.1.
     */
    static @Nullable String byApiKeys(ApiVersions.Keys keys) {
        if (keys.serves(LIST_TRANSACTIONS)) {
            return AT_LEAST_30;
        }
        if (keys.serves(DESCRIBE_PRODUCERS)) {
            return "at least 2.8";
        }
        return ApiRequirements.atFloor(keys) ? AT_LEAST_21 : null;
    }

    /** The release whose software supports {@code level} as its newest, or null before the table starts. */
    static @Nullable String releaseOf(int level) {
        Map.Entry<Integer, String> found = RELEASES.floorEntry(level);
        if (found == null) {
            return null;
        }
        return found.getKey().equals(RELEASES.lastKey()) ? "at least " + found.getValue() : found.getValue();
    }

    /**
     * KRaft clusters answer a quorum description; ZooKeeper brokers do not know the request. The quorum is
     * answered by its leader, which may be the broker that cannot be reached: no answer then says nothing
     * of the mode, unless the software is Kafka 4.0 or later, which has no ZooKeeper mode.
     */
    private static Mode mode(Admin admin, Await await, OptionalInt level) {
        try {
            await.get(
                    admin.describeMetadataQuorum(new DescribeMetadataQuorumOptions().timeoutMs(await.timeoutMs()))
                            .quorumInfo(),
                    Call.DESCRIBE_METADATA_QUORUM);
            return Mode.KRAFT;
        } catch (BrokerException e) {
            Mode decided = modeAfter(e, level);
            if (decided == null) {
                throw e;
            }
            return decided;
        }
    }

    /** What a failed quorum read says of the mode; null when it says nothing the caller should absorb. */
    static @Nullable Mode modeAfter(BrokerException failure, OptionalInt level) {
        if (failure.reason().equals(ErrorReasons.UNSUPPORTED_VERSION)) {
            return Mode.ZOOKEEPER;
        }
        if (failure.status() == Status.PERMISSION_DENIED) {
            return Mode.KRAFT;
        }
        if (failure.status() == Status.DEADLINE_EXCEEDED || failure.status() == Status.UNAVAILABLE) {
            return level.isPresent() && level.getAsInt() >= FENCED_BROKERS_LEVEL ? Mode.KRAFT : Mode.UNKNOWN;
        }
        return null;
    }

    /** Refuses a cluster before Kafka 2.1, naming what it reported and the range this driver supports. */
    public void require(String supportedVersions) {
        if (unsupported != null) {
            throw KafkaErrors.refused(
                    Status.FAILED_PRECONDITION,
                    ErrorReasons.UNSUPPORTED_VERSION,
                    "This cluster runs a Kafka " + BEFORE_21 + " (" + unsupported + "); the Kafka driver supports "
                            + supportedVersions + ".");
        }
    }

    /** The cluster in a few words, such as {@code 4.0, KRaft mode}. */
    public String describe() {
        return release + ", " + mode.text;
    }

    /** Whether the cluster runs consumer-protocol groups (KIP-848). */
    public boolean consumerProtocol() {
        return group.enabled();
    }

    /** Whether the cluster runs streams groups. */
    public boolean streamsGroups() {
        return streams.enabled();
    }

    /** Whether the cluster is known to run in KRaft mode. */
    public boolean kraft() {
        return mode == Mode.KRAFT;
    }

    /** Whether the cluster lists fenced brokers, which Kafka 4.0 added to the cluster description. */
    public boolean fencedBrokers() {
        return mode == Mode.KRAFT && metadataLevel.isPresent() && metadataLevel.getAsInt() >= FENCED_BROKERS_LEVEL;
    }

    /** Whether the cluster keeps eligible leader replicas (KIP-966). */
    public boolean eligibleLeaders() {
        return eligibleLeaderReplicas.enabled();
    }

    /**
     * Whether the cluster lists transactions and the producers in them (KIP-664), which Kafka 3.0 added. A 2.8
     * cluster serves neither {@code ListTransactions} nor {@code DescribeTransactions}, so neither its transactional
     * ids nor its hanging transactions are listed.
     */
    public boolean transactions() {
        // A cluster reporting metadata.version at all is 3.0 or later; below that, only its API keys say it is.
        return metadataLevel.isPresent() || release.equals(AT_LEAST_30);
    }

    /** Whether the cluster's release is known at all: false when it reports no {@code metadata.version} and no broker answered the probe. */
    public boolean named() {
        return !release.equals(UNKNOWN);
    }

    /** The capabilities this cluster has or lacks, each with its reason and, where an operator can change it, the remedy. */
    public Map<Capability, Assessment> assessments() {
        Map<Capability, Assessment> out = new LinkedHashMap<>();
        out.put(
                KafkaAccess.QUORUM,
                switch (mode) {
                    case KRAFT ->
                        Assessment.available("This cluster runs in KRaft mode, so its controller quorum is described.");
                    case ZOOKEEPER ->
                        Assessment.unavailable(
                                "This cluster runs in ZooKeeper mode, which has no KRaft controller quorum to describe.",
                                Assessment.Cause.MODE,
                                Optional.empty());
                    case UNKNOWN ->
                        Assessment.unknown(
                                "The cluster's mode is not established: the controller did not answer, so it is not"
                                        + " known whether a KRaft controller quorum exists to describe.");
                });
        out.put(
                KafkaAccess.CONSUMER_PROTOCOL_GROUPS,
                consumerProtocol()
                        ? Assessment.available("group.version is finalized at " + group.finalized() + ".")
                        : Assessment.unavailable(
                                "Consumer-protocol groups (KIP-848) need Kafka 4.0 or later with group.version finalized"
                                        + " at 1 or more; this cluster finalizes it at " + group.finalized() + ".",
                                causeOf(group),
                                enable("group.version", group)));
        out.put(KafkaAccess.TRANSACTION_LISTING, transactionListing());
        out.put(KafkaAccess.SHARE_GROUPS, shareAssessment());
        out.put(
                KafkaAccess.STREAMS_GROUPS,
                streamsGroups()
                        ? Assessment.available("streams.version is finalized at " + streams.finalized() + ".")
                        : Assessment.unavailable(
                                "Streams groups need streams.version finalized at 1 or more; this cluster finalizes it at "
                                        + streams.finalized() + ".",
                                causeOf(streams),
                                enable("streams.version", streams)));
        out.put(
                KafkaAccess.FENCED_BROKERS,
                fencedBrokers()
                        ? Assessment.available("The cluster lists fenced brokers.")
                        : Assessment.unavailable(
                                "Kafka before 4.0 does not list fenced brokers, so a fenced broker is missing from the"
                                        + " nodes instead of shown as fenced.",
                                kraft() ? Assessment.Cause.VERSION : Assessment.Cause.MODE,
                                Optional.empty()));
        out.put(
                KafkaAccess.ELIGIBLE_LEADERS,
                eligibleLeaders()
                        ? Assessment.available("eligible.leader.replicas.version is finalized at "
                                + eligibleLeaderReplicas.finalized() + ".")
                        : Assessment.unavailable(
                                "Eligible leader replicas (KIP-966) are not enabled on this cluster.",
                                causeOf(eligibleLeaderReplicas),
                                enable("eligible.leader.replicas.version", eligibleLeaderReplicas)));
        if (mode == Mode.ZOOKEEPER) {
            out.put(KafkaAccess.QUORUM, kraftOnly("the controller quorum"));
            out.put(KafkaAccess.FENCED_BROKERS, kraftOnly("listing fenced brokers"));
            out.put(KafkaAccess.ELIGIBLE_LEADERS, kraftOnly("eligible leader replicas"));
            out.put(KafkaAccess.SHARE_GROUPS, kraftOnly("share groups"));
            out.put(KafkaAccess.STREAMS_GROUPS, kraftOnly("streams groups"));
            out.put(KafkaAccess.CONSUMER_PROTOCOL_GROUPS, kraftOnly("consumer-protocol groups"));
        }
        return out;
    }

    /** A capability only KRaft clusters have, on a cluster that runs in ZooKeeper mode: no setting changes it. */
    private static Assessment kraftOnly(String what) {
        return Assessment.unavailable(
                "Only on KRaft clusters: " + what + " needs KRaft mode, and this cluster runs in ZooKeeper mode.",
                Assessment.Cause.MODE,
                Optional.empty());
    }

    /** Whether the cluster lists transactions, which Kafka 3.0 added, and why it does not when it cannot. */
    private Assessment transactionListing() {
        if (!named()) {
            return Assessment.unknown("The cluster's release is not established: it reports no " + METADATA
                    + " and no broker answered with the API keys it serves, so it is not known whether it lists"
                    + " transactions.");
        }
        if (transactions()) {
            return Assessment.available("The cluster lists transactions and the producers in them (KIP-664).");
        }
        return Assessment.unavailable(
                "Listing transactions needs Kafka 3.0 or later (KIP-664); this cluster's Kafka cannot list them, so"
                        + " open transactions are not shown.",
                Assessment.Cause.VERSION,
                Optional.of(new Remedy("Upgrade every broker to Kafka 3.0 or later.", "", "text/plain")));
    }

    private Assessment shareAssessment() {
        if (share.available()) {
            return Assessment.available("share.version is finalized at " + share.shareVersion() + ".");
        }
        return Assessment.unavailable(
                share.unavailableReason().orElse(""), share.remedy().map(text -> new Remedy(text, "", "text/plain")));
    }

    /**
     * Whether this cluster serves earliest-local and latest-tiered offsets, probed on one partition that exists.
     * Empty when no partition exists yet: a missing topic is not evidence the spec was accepted. A broker that
     * rejects the spec is unavailable, with its reason.
     */
    static Optional<Assessment> assessTieredOffsets(Admin admin, Await await) {
        Optional<TopicPartition> probe = firstPartition(admin, await);
        if (probe.isEmpty()) {
            return Optional.empty();
        }
        for (OffsetSpec spec : List.of(OffsetSpec.earliestLocal(), OffsetSpec.latestTiered())) {
            try {
                probeOffset(admin, await, probe.get(), spec);
            } catch (BrokerException e) {
                if (e.reason().equals(ErrorReasons.UNSUPPORTED_VERSION)) {
                    return Optional.of(Assessment.unavailable(e.getMessage(), Optional.empty()));
                }
                if (e.status() == Status.NOT_FOUND) {
                    return Optional.empty();
                }
                throw e;
            }
        }
        return Optional.of(Assessment.available("The cluster serves earliest local and latest tiered offsets."));
    }

    /** Any partition, so the offset spec is actually sent. Empty when the cluster has no topic yet. */
    private static Optional<TopicPartition> firstPartition(Admin admin, Await await) {
        Set<String> names = await.get(
                admin.listTopics(new ListTopicsOptions().listInternal(true).timeoutMs(await.timeoutMs()))
                        .names());
        if (names.isEmpty()) {
            return Optional.empty();
        }
        String name = names.iterator().next();
        TopicDescription description = await.get(admin.describeTopics(
                        TopicCollection.ofTopicNames(List.of(name)),
                        new DescribeTopicsOptions().timeoutMs(await.timeoutMs()))
                .topicNameValues()
                .get(name));
        if (description.partitions().isEmpty()) {
            return Optional.empty();
        }
        return Optional.of(
                new TopicPartition(name, description.partitions().getFirst().partition()));
    }

    private static void probeOffset(Admin admin, Await await, TopicPartition partition, OffsetSpec spec) {
        await.get(admin.listOffsets(
                        Map.of(partition, spec),
                        new ListOffsetsOptions(IsolationLevel.READ_COMMITTED).timeoutMs(await.timeoutMs()))
                .all());
    }

    /** A feature the software lacks needs an upgrade; one it supports but has not finalized needs a setting. */
    private static Assessment.Cause causeOf(Level level) {
        return level.supported() < 1 ? Assessment.Cause.VERSION : Assessment.Cause.CONFIGURATION;
    }

    /** The remedy that raises a feature, where the software supports it. */
    private static Optional<Remedy> enable(String feature, Level level) {
        if (level.supported() < 1) {
            return Optional.empty();
        }
        return Optional.of(new Remedy(
                "Enable the feature on the cluster.",
                "kafka-features.sh upgrade --feature " + feature + "=1",
                "text/plain"));
    }
}
