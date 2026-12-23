package io.github.sudoitir.openbroker.activemq.internal.admin;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowableOfType;

import io.github.sudoitir.openbroker.BrokerException;
import io.github.sudoitir.openbroker.NodeId;
import io.github.sudoitir.openbroker.NodeOutcome;
import io.github.sudoitir.openbroker.Partial;
import io.github.sudoitir.openbroker.Status;
import io.github.sudoitir.openbroker.activemq.ActiveMqKinds;
import io.github.sudoitir.openbroker.activemq.ActiveMqOptions;
import io.github.sudoitir.openbroker.model.ClusterMember;
import io.github.sudoitir.openbroker.model.NodeDescription;
import io.github.sudoitir.openbroker.model.Scope;
import io.github.sudoitir.openbroker.model.Serving;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class ActiveMqNodesTest {

    private static Map<String, String> groups(String value) {
        return Map.of(ActiveMqOptions.STORE_GROUPS, value);
    }

    @Test
    void twoIndependentServingNodesAreTwoBrokersOfANetworkAndPass() {
        try (Harness h = Harness.of(false, false)) {
            Partial<List<NodeDescription>> described = new ActiveMqNodes(h.cluster).describe(Scope.whole());

            assertThat(described.isComplete()).isTrue();
            assertThat(described.value())
                    .extracting(d -> d.membership().serving())
                    .containsExactly(Serving.ACTIVE, Serving.ACTIVE);
            assertThat(described.value())
                    .extracting(d -> d.membership().group().orElseThrow())
                    .containsExactly("node-1", "node-2");
            assertThat(h.context.serving().last("node-1")).contains(NodeId.of("node-1"));
            assertThat(h.context.serving().last("node-2")).contains(NodeId.of("node-2"));
        }
    }

    @Test
    void aPairWithTwoServingNodesFailsNamingBothAndTheGroup() {
        try (Harness h = Harness.pair(false, false)) {
            BrokerException e = catchThrowableOfType(
                    BrokerException.class, () -> new ActiveMqNodes(h.cluster).describe(Scope.whole()));

            assertThat(e.status()).isEqualTo(Status.FAILED_PRECONDITION);
            assertThat(e.getMessage()).contains("node-1").contains("node-2").contains("node-1+node-2");
        }
    }

    @Test
    void aStandbyInAPairBesideAnIndependentBrokerIsDescribedWithItsOwnGroup() {
        try (Harness h = Harness.of(groups("node-1,node-2"), true, false, false)) {
            Partial<List<NodeDescription>> described = new ActiveMqNodes(h.cluster).describe(Scope.whole());

            assertThat(described.value())
                    .extracting(d -> d.membership().group().orElseThrow())
                    .containsExactly("node-1+node-2", "node-1+node-2", "node-3");
            assertThat(described.value())
                    .extracting(d -> d.membership().serving())
                    .containsExactly(Serving.STANDBY, Serving.ACTIVE, Serving.ACTIVE);
        }
    }

    @Test
    void twoPairsGiveTwoMembersWithTheirOwnReplicas() {
        try (Harness h = Harness.of(groups("node-1,node-2;node-3,node-4"), false, true, false, true)) {
            Partial<List<ClusterMember>> members = new ActiveMqNodes(h.cluster).members(Scope.whole());

            assertThat(members.value())
                    .extracting(ClusterMember::nativeId)
                    .containsExactly("node-1+node-2", "node-3+node-4");
            assertThat(members.value()).allSatisfy(m -> assertThat(m.replicas()).hasSize(2));
            assertThat(members.value().get(1).replicas().getFirst().endpoint().address())
                    .isEqualTo("tcp://127.0.0.1:61618");
            assertThat(members.outcomes()).hasSize(4).containsEntry(NodeId.of("node-4"), NodeOutcome.APPLIED);
        }
    }

    @Test
    void aNodeSaysWhetherItKeepsMessagesAndWhereItTakesClientsWithoutTheirOptions() {
        try (Harness h = Harness.of(false)) {
            NodeDescription node =
                    new ActiveMqNodes(h.cluster).describe(Scope.whole()).value().getFirst();

            assertThat(node.attributes().raw(ActiveMqKinds.PERSISTENT)).contains(true);
            assertThat(node.attributes().raw(ActiveMqKinds.TRANSPORT_CONNECTORS))
                    .contains(Map.of("openwire", "tcp://fake:61616", "ssl", "ssl://fake:61617"));
            assertThat(node.toString()).doesNotContain("hunter2");
        }
    }

    @Test
    void aNodeThatDoesNotSayLeavesBothOut() {
        try (Harness h = Harness.of(false)) {
            h.brokers.getFirst().attributes(FakeBroker.BROKER).remove("Persistent");
            h.brokers.getFirst().attributes(FakeBroker.BROKER).remove("TransportConnectors");

            NodeDescription node =
                    new ActiveMqNodes(h.cluster).describe(Scope.whole()).value().getFirst();

            assertThat(node.attributes().raw(ActiveMqKinds.PERSISTENT)).isEmpty();
            assertThat(node.attributes().raw(ActiveMqKinds.TRANSPORT_CONNECTORS))
                    .isEmpty();
        }
    }

    @Test
    void aNodeScopeNamesOnlyThatNodesMember() {
        try (Harness h = Harness.of(false, false)) {
            Partial<List<ClusterMember>> members =
                    new ActiveMqNodes(h.cluster).members(Scope.node(NodeId.of("node-2")));

            assertThat(members.value()).extracting(ClusterMember::nativeId).containsExactly("node-2");
        }
    }
}
