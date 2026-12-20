package io.github.sudoitir.openbroker.activemq.internal.admin;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowableOfType;

import io.github.sudoitir.openbroker.BrokerException;
import io.github.sudoitir.openbroker.Deadline;
import io.github.sudoitir.openbroker.ErrorReasons;
import io.github.sudoitir.openbroker.NodeId;
import io.github.sudoitir.openbroker.NodeOutcome;
import io.github.sudoitir.openbroker.Partial;
import io.github.sudoitir.openbroker.Status;
import io.github.sudoitir.openbroker.activemq.ActiveMqMetricKeys;
import io.github.sudoitir.openbroker.activemq.ActiveMqOptions;
import io.github.sudoitir.openbroker.activemq.internal.jolokia.JolokiaErrors;
import io.github.sudoitir.openbroker.model.ClusterMember;
import io.github.sudoitir.openbroker.model.Designation;
import io.github.sudoitir.openbroker.model.MetricKeys;
import io.github.sudoitir.openbroker.model.MetricValue;
import io.github.sudoitir.openbroker.model.NodeDescription;
import io.github.sudoitir.openbroker.model.Scope;
import io.github.sudoitir.openbroker.model.Serving;
import java.time.Clock;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class ClusterTest {

    private static Deadline deadline() {
        return Deadline.after(Duration.ofSeconds(5), Clock.systemUTC());
    }

    @Test
    void theManagementNodeIsTheFirstThatAnswersAsLiveAndIsRemembered() {
        try (Harness h = Harness.pair(true, false)) {
            Cluster.Management first = h.cluster.management(deadline());

            assertThat(first.node().id()).isEqualTo(NodeId.of("node-2"));
            assertThat(h.context.serving().last()).contains(NodeId.of("node-2"));
            int standbyRequests = h.servers.get(0).received().size();

            Cluster.Management again = h.cluster.management(deadline());

            assertThat(again.node().id()).isEqualTo(NodeId.of("node-2"));
            assertThat(h.servers.get(0).received())
                    .as("the last-served node is asked first")
                    .hasSize(standbyRequests);
        }
    }

    @Test
    void liveGivesOneNodePerGroupAndRemembersEachOne() {
        try (Harness h = Harness.of(Map.of(ActiveMqOptions.STORE_GROUPS, "node-1,node-2"), true, false, false)) {
            List<Cluster.Live> live = h.cluster.live(deadline(), h.cluster.nodes());

            assertThat(live).extracting(l -> l.group().id()).containsExactly("node-1+node-2", "node-3");
            assertThat(live)
                    .extracting(l -> l.management().node().id())
                    .containsExactly(NodeId.of("node-2"), NodeId.of("node-3"));
            assertThat(h.context.serving().last("node-1+node-2")).contains(NodeId.of("node-2"));
            assertThat(h.context.serving().last("node-3")).contains(NodeId.of("node-3"));
        }
    }

    @Test
    void aGroupWithNoLiveNodeFailsAloneAndTheOthersAnswer() {
        try (Harness h = Harness.of(Map.of(ActiveMqOptions.STORE_GROUPS, "node-1,node-2"), true, true, false)) {
            List<Cluster.Live> live = h.cluster.live(deadline(), h.cluster.nodes());

            assertThat(live.get(0).management()).isNull();
            assertThat(live.get(0).failure().getMessage()).contains("standby");
            assertThat(live.get(0).nodes()).hasSize(2);
            assertThat(live.get(1).management().node().id()).isEqualTo(NodeId.of("node-3"));
        }
    }

    @Test
    void liveAmongOneNodeAsksOnlyThatNodesGroup() {
        try (Harness h = Harness.of(false, false)) {
            List<Cluster.Live> live =
                    h.cluster.live(deadline(), List.of(h.cluster.nodes().get(1)));

            assertThat(live).hasSize(1);
            assertThat(live.getFirst().management().node().id()).isEqualTo(NodeId.of("node-2"));
            assertThat(h.servers.get(0).received()).isEmpty();
        }
    }

    @Test
    void aSingleManagementNodeCannotBeChosenAmongSeveralBrokers() {
        try (Harness h = Harness.of(false, false)) {
            BrokerException e = catchThrowableOfType(BrokerException.class, () -> h.cluster.management(deadline()));

            assertThat(e.status()).isEqualTo(Status.INVALID_ARGUMENT);
            assertThat(e.getMessage()).contains("2 brokers");
        }
    }

    @Test
    void whenTheLiveNodeStopsAnsweringTheOtherTakesOver() {
        try (Harness h = Harness.pair(false, true)) {
            assertThat(h.cluster.management(deadline()).node().id()).isEqualTo(NodeId.of("node-1"));
            h.servers.get(0).close();
            h.brokers.get(1).attributes(FakeBroker.BROKER).put("Slave", false);

            assertThat(h.cluster.management(deadline()).node().id()).isEqualTo(NodeId.of("node-2"));
        }
    }

    @Test
    void aNodeWithNoJolokiaEndpointCannotBeManagedAndNamesTheRemedy() {
        try (Harness h = new Harness(List.of(Harness.node("node-1", null, 61616)))) {
            BrokerException e = catchThrowableOfType(BrokerException.class, () -> h.cluster.management(deadline()));

            assertThat(e.status()).isEqualTo(Status.FAILED_PRECONDITION);
            assertThat(e.info().metadata()).containsEntry(JolokiaErrors.REMEDY, JolokiaErrors.REMOTE_ACCESS);
        }
    }

    @Test
    void whenNoNodeAnswersTheFirstFailureIsThrown() {
        try (Harness h = Harness.pair(false, false)) {
            h.servers.forEach(s -> s.close());

            BrokerException e = catchThrowableOfType(BrokerException.class, () -> h.cluster.management(deadline()));

            assertThat(e.reason()).isEqualTo(ErrorReasons.UNREACHABLE);
            assertThat(e.node()).contains(NodeId.of("node-1"));
            assertThat(JolokiaErrors.remedy(e)).isPresent();
        }
    }

    @Test
    void onlyStandbysIsUnavailable() {
        try (Harness h = Harness.pair(true, true)) {
            BrokerException e = catchThrowableOfType(BrokerException.class, () -> h.cluster.management(deadline()));

            assertThat(e.status()).isEqualTo(Status.UNAVAILABLE);
            assertThat(e.getMessage()).contains("standby");
        }
    }

    @Test
    void describeSaysWhichNodeServesAndWhichIsStandby() {
        try (Harness h = Harness.pair(true, false)) {
            Partial<List<NodeDescription>> described = new ActiveMqNodes(h.cluster).describe(Scope.whole());

            assertThat(described.isComplete()).isTrue();
            assertThat(described.value())
                    .extracting(d -> d.membership().serving())
                    .containsExactly(Serving.STANDBY, Serving.ACTIVE);
            NodeDescription live = described.value().get(1);
            assertThat(live.membership().group()).contains("node-1+node-2");
            assertThat(live.membership().designation()).isEqualTo(Designation.NONE);
            assertThat(live.version()).contains("6.4.0");
            assertThat(live.nativeId()).isEqualTo("localhost");
            assertThat(h.context.serving().last()).contains(NodeId.of("node-2"));
        }
    }

    @Test
    void describeReportsMemoryAndStoreAgainstTheirLimitsAndLeavesOutANoLimit() {
        try (Harness h = Harness.of(false)) {
            NodeDescription node =
                    new ActiveMqNodes(h.cluster).describe(Scope.whole()).value().get(0);

            assertThat(node.attributes().get(MetricKeys.NODE_MEMORY_LIMIT)).contains(MetricValue.exact(1_000_000));
            assertThat(node.attributes().get(MetricKeys.NODE_MEMORY_USED)).contains(MetricValue.estimate(420_000));
            assertThat(node.attributes().get(MetricKeys.NODE_STORE_LIMIT)).contains(MetricValue.exact(2_000_000));
            assertThat(node.attributes().get(MetricKeys.NODE_STORE_USED)).contains(MetricValue.estimate(1_820_000));
            // A temporary store with no limit is left out, never reported as zero.
            assertThat(node.attributes().get(ActiveMqMetricKeys.TEMP_STORE_LIMIT))
                    .isEmpty();
            assertThat(node.attributes().get(ActiveMqMetricKeys.TEMP_STORE_USED))
                    .isEmpty();
        }
    }

    @Test
    void aNodeThatCannotBeReadIsPartialNotFatal() {
        try (Harness h = Harness.pair(false, true)) {
            h.servers.get(1).close();

            Partial<List<NodeDescription>> described = new ActiveMqNodes(h.cluster).describe(Scope.whole());

            assertThat(described.value()).hasSize(1);
            assertThat(described.outcomes().get(NodeId.of("node-1"))).isEqualTo(NodeOutcome.APPLIED);
            assertThat(described.outcomes().get(NodeId.of("node-2"))).isNotEqualTo(NodeOutcome.APPLIED);
            assertThat(described.failures()).containsKey(NodeId.of("node-2"));
        }
    }

    @Test
    void aNodeWithNoManagementEndpointFailsAloneInTheDescription() {
        try (Harness h = new Harness(List.of(Harness.node("node-1", null, 61616)))) {
            Partial<List<NodeDescription>> described = new ActiveMqNodes(h.cluster).describe(Scope.whole());

            assertThat(described.value()).isEmpty();
            assertThat(described.failures().get(NodeId.of("node-1")).status()).isEqualTo(Status.FAILED_PRECONDITION);
        }
    }

    @Test
    void twoNodesServingAtOnceIsAFailedPrecondition() {
        try (Harness h = Harness.pair(false, false)) {
            BrokerException e = catchThrowableOfType(
                    BrokerException.class, () -> new ActiveMqNodes(h.cluster).describe(Scope.whole()));

            assertThat(e.status()).isEqualTo(Status.FAILED_PRECONDITION);
            assertThat(e.reason()).isEqualTo(ErrorReasons.PRECONDITION_FAILED);
        }
    }

    @Test
    void aDeclaredStoreGroupIsOneMemberOfUndesignatedReplicas() {
        try (Harness h = Harness.pair(false, true)) {
            Partial<List<ClusterMember>> members = new ActiveMqNodes(h.cluster).members(Scope.whole());

            assertThat(members.value()).hasSize(1);
            ClusterMember group = members.value().getFirst();
            assertThat(group.nativeId()).isEqualTo("node-1+node-2");
            assertThat(group.replicas())
                    .hasSize(2)
                    .allSatisfy(r -> assertThat(r.designation()).isEqualTo(Designation.NONE));
            assertThat(group.replicas().getFirst().endpoint().address()).isEqualTo("tcp://127.0.0.1:61616");
        }
    }
}
