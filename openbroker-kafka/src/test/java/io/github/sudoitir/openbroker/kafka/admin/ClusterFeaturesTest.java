package io.github.sudoitir.openbroker.kafka.admin;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.sudoitir.openbroker.BrokerException;
import io.github.sudoitir.openbroker.Deadline;
import io.github.sudoitir.openbroker.ErrorReasons;
import io.github.sudoitir.openbroker.NodeId;
import io.github.sudoitir.openbroker.Status;
import io.github.sudoitir.openbroker.access.Assessment;
import io.github.sudoitir.openbroker.kafka.messaging.ShareFeatures;
import java.time.Clock;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.DescribeFeaturesOptions;
import org.apache.kafka.clients.admin.DescribeFeaturesResult;
import org.apache.kafka.clients.admin.DescribeMetadataQuorumOptions;
import org.apache.kafka.clients.admin.DescribeMetadataQuorumResult;
import org.apache.kafka.clients.admin.FeatureMetadata;
import org.apache.kafka.clients.admin.QuorumInfo;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.errors.UnsupportedVersionException;
import org.apache.kafka.common.internals.KafkaFutureImpl;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentMatchers;
import org.mockito.Mockito;

class ClusterFeaturesTest {

    private static final ClusterFeatures.Level OFF = new ClusterFeatures.Level(0, 0);

    private static ClusterFeatures features(
            boolean kraft, String release, OptionalInt level, ClusterFeatures.Level group) {
        return new ClusterFeatures(
                kraft ? ClusterFeatures.Mode.KRAFT : ClusterFeatures.Mode.ZOOKEEPER,
                release,
                level,
                null,
                group,
                OFF,
                OFF,
                OFF,
                new ShareFeatures(0, 0, false));
    }

    @Test
    void eachReleaseIsToldApartByTheNewestLevelItsSoftwareSupports() {
        assertThat(ClusterFeatures.releaseOf(7)).isEqualTo("3.3");
        assertThat(ClusterFeatures.releaseOf(11)).isEqualTo("3.5");
        assertThat(ClusterFeatures.releaseOf(19)).isEqualTo("3.7");
        assertThat(ClusterFeatures.releaseOf(21)).isEqualTo("3.9");
        assertThat(ClusterFeatures.releaseOf(25)).isEqualTo("4.0");
        assertThat(ClusterFeatures.releaseOf(27)).isEqualTo("4.1");
    }

    @Test
    void theNewestKnownReleaseIsOnlyAtLeast() {
        assertThat(ClusterFeatures.releaseOf(33)).isEqualTo("at least 4.4");
        assertThat(ClusterFeatures.releaseOf(34)).isEqualTo("at least 4.4");
    }

    @Test
    void aLevelBelowTheTableIsNoRelease() {
        assertThat(ClusterFeatures.releaseOf(6)).isNull();
    }

    @Test
    void aClusterBeforeTwoOneIsRefusedNamingWhatWasFound() {
        ClusterFeatures old = new ClusterFeatures(
                ClusterFeatures.Mode.ZOOKEEPER,
                "before 2.1",
                OptionalInt.empty(),
                "it serves Produce up to version 6 and Fetch up to version 8",
                OFF,
                OFF,
                OFF,
                OFF,
                new ShareFeatures(0, 0, false));

        assertThatThrownBy(() -> old.require("[2.1.0,)")).isInstanceOfSatisfying(BrokerException.class, e -> {
            assertThat(e.status()).isEqualTo(Status.FAILED_PRECONDITION);
            assertThat(e.reason()).isEqualTo(ErrorReasons.UNSUPPORTED_VERSION);
            assertThat(e.getMessage())
                    .contains("before 2.1")
                    .contains("Produce up to version 6")
                    .contains("[2.1.0,)");
        });
    }

    @Test
    void aClusterNamedByItsApiKeysIsNotRefused() {
        ClusterFeatures kafka28 = new ClusterFeatures(
                ClusterFeatures.Mode.ZOOKEEPER,
                "at least 2.8",
                OptionalInt.empty(),
                null,
                OFF,
                OFF,
                OFF,
                OFF,
                new ShareFeatures(0, 0, false));

        kafka28.require("[2.8.0,)");
        assertThat(kafka28.describe()).isEqualTo("at least 2.8, ZooKeeper mode");
        assertThat(kafka28.transactions()).isFalse();
    }

    @Test
    void aSupportedClusterIsDescribedByReleaseAndMode() {
        assertThat(features(false, "at least 3.0", OptionalInt.empty(), OFF).describe())
                .isEqualTo("at least 3.0, ZooKeeper mode");
        assertThat(features(true, "4.0", OptionalInt.of(25), OFF).describe()).isEqualTo("4.0, KRaft mode");
        features(true, "4.0", OptionalInt.of(25), OFF).require("[2.8.0,)");
    }

    @Test
    void aZooKeeperClusterLacksTheQuorumTheConsumerProtocolAndFencedBrokers() {
        Map<io.github.sudoitir.openbroker.access.Capability, Assessment> out =
                features(false, "3.9", OptionalInt.of(21), OFF).assessments();

        assertThat(out.get(KafkaAccess.QUORUM).status()).isEqualTo(Assessment.Status.UNAVAILABLE);
        assertThat(out.get(KafkaAccess.QUORUM).reason())
                .isEqualTo("Only on KRaft clusters: the controller quorum needs KRaft mode, and this cluster runs"
                        + " in ZooKeeper mode.");
        assertThat(List.of(
                        KafkaAccess.QUORUM,
                        KafkaAccess.FENCED_BROKERS,
                        KafkaAccess.ELIGIBLE_LEADERS,
                        KafkaAccess.SHARE_GROUPS,
                        KafkaAccess.STREAMS_GROUPS,
                        KafkaAccess.CONSUMER_PROTOCOL_GROUPS))
                .allSatisfy(capability -> {
                    Assessment assessment = out.get(capability);
                    assertThat(assessment.status()).isEqualTo(Assessment.Status.UNAVAILABLE);
                    assertThat(assessment.cause()).hasValue(Assessment.Cause.MODE);
                    assertThat(assessment.reason()).startsWith("Only on KRaft clusters");
                    assertThat(assessment.remedy()).isEmpty();
                });
    }

    @Test
    void aKraftClusterOfKafkaFourOffersTheConsumerProtocolAndNamesTheRemedyWhereItIsOff() {
        ClusterFeatures on = features(true, "4.0", OptionalInt.of(25), new ClusterFeatures.Level(1, 1));
        ClusterFeatures off = features(true, "4.0", OptionalInt.of(25), new ClusterFeatures.Level(0, 1));

        assertThat(on.consumerProtocol()).isTrue();
        assertThat(on.fencedBrokers()).isTrue();
        assertThat(on.assessments().get(KafkaAccess.QUORUM).status()).isEqualTo(Assessment.Status.AVAILABLE);
        assertThat(on.assessments().get(KafkaAccess.CONSUMER_PROTOCOL_GROUPS).status())
                .isEqualTo(Assessment.Status.AVAILABLE);
        assertThat(off.consumerProtocol()).isFalse();
        assertThat(off.assessments().get(KafkaAccess.CONSUMER_PROTOCOL_GROUPS).remedy())
                .hasValueSatisfying(
                        r -> assertThat(r.snippet()).isEqualTo("kafka-features.sh upgrade --feature group.version=1"));
    }

    @Test
    void fencedBrokersNeedKraftAndKafkaFour() {
        assertThat(features(true, "3.9", OptionalInt.of(21), OFF).fencedBrokers())
                .isFalse();
        assertThat(features(false, "4.0", OptionalInt.of(25), OFF).fencedBrokers())
                .isFalse();
        assertThat(features(true, "4.0", OptionalInt.of(25), OFF).fencedBrokers())
                .isTrue();
    }

    @Test
    void aClusterWithEveryFeatureOnDeclaresEveryCapabilityAvailable() {
        ClusterFeatures.Level on = new ClusterFeatures.Level(1, 1);
        ClusterFeatures all = new ClusterFeatures(
                ClusterFeatures.Mode.KRAFT,
                "4.4",
                OptionalInt.of(33),
                null,
                on,
                on,
                on,
                on,
                new ShareFeatures(2, 2, true));

        assertThat(all.streamsGroups()).isTrue();
        assertThat(all.eligibleLeaders()).isTrue();
        assertThat(all.assessments().values())
                .allSatisfy(a -> assertThat(a.status()).isEqualTo(Assessment.Status.AVAILABLE));
    }

    @Test
    void aGapNamesItsRemedyOnlyWhereTheSoftwareHasTheFeature() {
        ClusterFeatures.Level absent = new ClusterFeatures.Level(0, 0);
        ClusterFeatures.Level supported = new ClusterFeatures.Level(0, 1);
        ClusterFeatures cluster = new ClusterFeatures(
                ClusterFeatures.Mode.KRAFT,
                "4.0",
                OptionalInt.of(25),
                null,
                supported,
                absent,
                supported,
                OFF,
                new ShareFeatures(0, 1, true));
        var out = cluster.assessments();

        assertThat(out.get(KafkaAccess.STREAMS_GROUPS).remedy()).isEmpty();
        assertThat(out.get(KafkaAccess.ELIGIBLE_LEADERS).remedy())
                .hasValueSatisfying(r -> assertThat(r.snippet()).contains("eligible.leader.replicas.version=1"));
        assertThat(out.get(KafkaAccess.SHARE_GROUPS).status()).isEqualTo(Assessment.Status.UNAVAILABLE);
        assertThat(out.get(KafkaAccess.SHARE_GROUPS).remedy()).isPresent();
    }

    private static BrokerException failure(Status status, String reason) {
        return KafkaErrors.refused(status, reason, "x");
    }

    @Test
    void aQuorumReadThatGetsNoAnswerLeavesTheModeUnknownBeforeKafkaFour() {
        BrokerException silent = failure(Status.DEADLINE_EXCEEDED, "DEADLINE_EXCEEDED");

        assertThat(ClusterFeatures.modeAfter(silent, OptionalInt.of(21))).isEqualTo(ClusterFeatures.Mode.UNKNOWN);
        assertThat(ClusterFeatures.modeAfter(silent, OptionalInt.empty())).isEqualTo(ClusterFeatures.Mode.UNKNOWN);
        assertThat(ClusterFeatures.modeAfter(failure(Status.UNAVAILABLE, ErrorReasons.UNREACHABLE), OptionalInt.of(21)))
                .isEqualTo(ClusterFeatures.Mode.UNKNOWN);
    }

    @Test
    void aQuorumReadThatGetsNoAnswerIsKraftFromKafkaFourBecauseItHasNoZooKeeper() {
        assertThat(ClusterFeatures.modeAfter(
                        failure(Status.DEADLINE_EXCEEDED, "DEADLINE_EXCEEDED"), OptionalInt.of(25)))
                .isEqualTo(ClusterFeatures.Mode.KRAFT);
    }

    @Test
    void otherQuorumAnswersDecideTheModeOrAreNotAbsorbed() {
        assertThat(ClusterFeatures.modeAfter(
                        failure(Status.UNIMPLEMENTED, ErrorReasons.UNSUPPORTED_VERSION), OptionalInt.empty()))
                .isEqualTo(ClusterFeatures.Mode.ZOOKEEPER);
        assertThat(ClusterFeatures.modeAfter(
                        failure(Status.PERMISSION_DENIED, ErrorReasons.NOT_AUTHORIZED), OptionalInt.empty()))
                .isEqualTo(ClusterFeatures.Mode.KRAFT);
        assertThat(ClusterFeatures.modeAfter(
                        failure(Status.INTERNAL, ErrorReasons.UNEXPECTED_SYSTEM), OptionalInt.empty()))
                .isNull();
    }

    @Test
    void anUnknownModeIsSaidSoAndSkipsWhatOnlyKraftHas() {
        ClusterFeatures unknown = new ClusterFeatures(
                ClusterFeatures.Mode.UNKNOWN,
                "3.6",
                OptionalInt.of(14),
                null,
                OFF,
                OFF,
                OFF,
                OFF,
                new ShareFeatures(0, 0, false));

        assertThat(unknown.describe()).isEqualTo("3.6, mode unknown (the controller did not answer)");
        assertThat(unknown.mode().attribute()).isEqualTo("unknown");
        assertThat(unknown.kraft()).isFalse();
        assertThat(unknown.fencedBrokers()).isFalse();
        assertThat(unknown.assessments().get(KafkaAccess.QUORUM).status()).isEqualTo(Assessment.Status.UNKNOWN);
        assertThat(unknown.assessments().get(KafkaAccess.QUORUM).reason()).contains("did not answer");
    }

    @Test
    void aClusterThatDidNotAnswerIsUnknownAndNotUnsupported() {
        ClusterFeatures unread = ClusterFeatures.unread();

        unread.require("[2.8.0,)");
        assertThat(unread.mode()).isEqualTo(ClusterFeatures.Mode.UNKNOWN);
        assertThat(unread.consumerProtocol()).isFalse();
    }

    @Test
    void transactionListingIsDeclaredPerWhatTheClusterIsKnownToHave() {
        Assessment listed =
                features(true, "3.6", OptionalInt.of(19), OFF).assessments().get(KafkaAccess.TRANSACTION_LISTING);
        Assessment atLeast30 = features(false, "at least 3.0", OptionalInt.empty(), OFF)
                .assessments()
                .get(KafkaAccess.TRANSACTION_LISTING);
        Assessment kafka28 = features(false, "at least 2.8", OptionalInt.empty(), OFF)
                .assessments()
                .get(KafkaAccess.TRANSACTION_LISTING);
        Assessment unnamed = features(false, "unknown", OptionalInt.empty(), OFF)
                .assessments()
                .get(KafkaAccess.TRANSACTION_LISTING);

        assertThat(listed.status()).isEqualTo(Assessment.Status.AVAILABLE);
        assertThat(atLeast30.status()).isEqualTo(Assessment.Status.AVAILABLE);
        // A 2.8 cluster is declared without the feature, never emulated.
        assertThat(kafka28.status()).isEqualTo(Assessment.Status.UNAVAILABLE);
        assertThat(kafka28.reason()).contains("Kafka 3.0 or later");
        // A broker that did not answer the probe is not an old broker.
        assertThat(unnamed.status()).isEqualTo(Assessment.Status.UNKNOWN);
        assertThat(unnamed.reason()).contains("not established");
    }

    @Test
    void aReleaseIsNamedOnlyWhenSomethingSaidWhatItIs() {
        assertThat(features(false, "unknown", OptionalInt.empty(), OFF).named()).isFalse();
        assertThat(features(false, "at least 2.8", OptionalInt.empty(), OFF).named())
                .isTrue();
    }

    /** An Admin whose cluster reports no features and does not know the quorum request: a ZooKeeper-mode broker. */
    private static Admin zooKeeperAdmin() {
        FeatureMetadata metadata = Mockito.mock(FeatureMetadata.class);
        Mockito.when(metadata.supportedFeatures()).thenReturn(Map.of());
        Mockito.when(metadata.finalizedFeatures()).thenReturn(Map.of());
        DescribeFeaturesResult features = Mockito.mock(DescribeFeaturesResult.class);
        Mockito.when(features.featureMetadata()).thenReturn(KafkaFuture.completedFuture(metadata));
        KafkaFutureImpl<QuorumInfo> quorum = new KafkaFutureImpl<>();
        quorum.completeExceptionally(new UnsupportedVersionException("no quorum"));
        DescribeMetadataQuorumResult quorumResult = Mockito.mock(DescribeMetadataQuorumResult.class);
        Mockito.when(quorumResult.quorumInfo()).thenReturn(quorum);
        Admin admin = Mockito.mock(Admin.class);
        Mockito.when(admin.describeFeatures(ArgumentMatchers.any(DescribeFeaturesOptions.class)))
                .thenReturn(features);
        Mockito.when(admin.describeMetadataQuorum(ArgumentMatchers.any(DescribeMetadataQuorumOptions.class)))
                .thenReturn(quorumResult);
        return admin;
    }

    private static Await await() {
        Clock clock = Clock.systemUTC();
        return new Await(Deadline.after(Duration.ofSeconds(10), clock), clock, NodeId.of("n"));
    }

    @Test
    void aClusterWithoutAMetadataVersionIsNamedByTheKeysItServes() {
        Admin admin = zooKeeperAdmin();

        ClusterFeatures twoEight = ClusterFeatures.read(
                admin,
                await(),
                () -> Optional.of(
                        new ApiVersions.Keys(Map.of((short) 0, 9, (short) 1, 12, (short) 18, 3, (short) 61, 0))));
        ClusterFeatures threeZero = ClusterFeatures.read(
                admin,
                await(),
                () -> Optional.of(
                        new ApiVersions.Keys(Map.of((short) 0, 9, (short) 1, 12, (short) 61, 0, (short) 66, 0))));
        ClusterFeatures silent = ClusterFeatures.read(admin, await(), Optional::empty);

        assertThat(twoEight.describe()).isEqualTo("at least 2.8, ZooKeeper mode");
        assertThat(twoEight.transactions()).isFalse();
        assertThat(threeZero.transactions()).isTrue();
        // A broker that did not answer the probe is unnamed and not refused.
        silent.require("[2.8.0,)");
        assertThat(silent.named()).isFalse();
    }

    @Test
    void aClusterBelowTheFloorIsRefusedBeforeAnyAdminCall() {
        // Kafka 2.0 serves Produce 6 and Fetch 8; the Admin client would answer its first call with its own exception.
        Admin neverCalled = org.mockito.Mockito.mock(Admin.class, invocation -> {
            throw new AssertionError("The Admin client must not be asked: " + invocation.getMethod());
        });
        ClusterFeatures old = ClusterFeatures.read(
                neverCalled,
                await(),
                () -> Optional.of(new ApiVersions.Keys(Map.of((short) 0, 6, (short) 1, 8, (short) 18, 2))));

        assertThatThrownBy(() -> old.require("[2.1.0,)"))
                .isInstanceOf(BrokerException.class)
                .hasMessageContaining("before 2.1")
                .hasMessageContaining("Produce up to version 6")
                .hasMessageContaining("[2.1.0,)");
    }

    @Test
    void aClusterAtTheFloorIsNamedKafka21AndLacksTheTransactionListing() {
        ClusterFeatures kafka21 = ClusterFeatures.read(
                zooKeeperAdmin(),
                await(),
                () -> Optional.of(new ApiVersions.Keys(Map.of((short) 0, 7, (short) 1, 10, (short) 18, 2))));

        kafka21.require("[2.1.0,)");
        assertThat(kafka21.describe()).isEqualTo("at least 2.1, ZooKeeper mode");
        assertThat(kafka21.transactions()).isFalse();
    }
}
