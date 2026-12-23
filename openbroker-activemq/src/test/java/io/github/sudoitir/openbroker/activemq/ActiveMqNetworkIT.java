package io.github.sudoitir.openbroker.activemq;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.sudoitir.openbroker.BrokerDrivers;
import io.github.sudoitir.openbroker.ClusterConnection;
import io.github.sudoitir.openbroker.ConnectOptions;
import io.github.sudoitir.openbroker.NodeId;
import io.github.sudoitir.openbroker.NodeSpec;
import io.github.sudoitir.openbroker.Partial;
import io.github.sudoitir.openbroker.messaging.BulkOutcome;
import io.github.sudoitir.openbroker.messaging.Count;
import io.github.sudoitir.openbroker.messaging.Disposition;
import io.github.sudoitir.openbroker.messaging.Message;
import io.github.sudoitir.openbroker.messaging.MessageAction;
import io.github.sudoitir.openbroker.messaging.MessageBody;
import io.github.sudoitir.openbroker.messaging.OutboundMessage;
import io.github.sudoitir.openbroker.messaging.Receiver;
import io.github.sudoitir.openbroker.messaging.ReceiverOptions;
import io.github.sudoitir.openbroker.messaging.Selection;
import io.github.sudoitir.openbroker.messaging.SendTarget;
import io.github.sudoitir.openbroker.model.ClusterMember;
import io.github.sudoitir.openbroker.model.NodeDescription;
import io.github.sudoitir.openbroker.model.Resource;
import io.github.sudoitir.openbroker.model.ResourceId;
import io.github.sudoitir.openbroker.model.ResourceQuery;
import io.github.sudoitir.openbroker.model.RouteClass;
import io.github.sudoitir.openbroker.model.RouteEndpoint;
import io.github.sudoitir.openbroker.model.Scope;
import io.github.sudoitir.openbroker.model.Serving;
import io.github.sudoitir.openbroker.model.StandardAttributes;
import io.github.sudoitir.openbroker.operation.Operation;
import io.github.sudoitir.openbroker.operation.OperationResult;
import io.github.sudoitir.openbroker.operation.Precondition;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.function.Predicate;
import java.util.function.Supplier;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.Network;

/**
 * Two independent brokers joined by a duplex network connector, declared as two nodes and no {@code
 * activemq.store_groups}: both serve, each is a member of its own, and work scoped to a node reaches that broker only.
 */
class ActiveMqNetworkIT {

    private static final NodeId A = NodeId.of("broker-a");
    private static final NodeId B = NodeId.of("broker-b");

    private static final String CONNECTOR = """
            <networkConnectors>
                <networkConnector name="a-to-b" uri="static:(tcp://broker-b:61616)" duplex="true"
                                  userName="admin" password="admin"/>
            </networkConnectors>
            """;

    private static Network network;
    private static GenericContainer<?> brokerA;
    private static GenericContainer<?> brokerB;
    private static BrokerDrivers drivers;
    private static ClusterConnection connection;

    @BeforeAll
    static void start() {
        TestPki pki = new TestPki();
        network = Network.newNetwork();
        // B first: A's connector dials it as it starts.
        brokerB = TestBroker.container(TestBroker.image(), pki, "broker-b", "")
                .withNetwork(network)
                .withNetworkAliases("broker-b");
        brokerB.start();
        brokerA = TestBroker.container(TestBroker.image(), pki, "broker-a", CONNECTOR)
                .withNetwork(network)
                .withNetworkAliases("broker-a");
        brokerA.start();
        List<NodeSpec> nodes = List.of(
                TestBroker.node(brokerA, "broker-a", true, false), TestBroker.node(brokerB, "broker-b", true, false));
        drivers = BrokerDrivers.of(List.of(new ActiveMqDriver()));
        connection = drivers.connect(
                TestBroker.request(nodes, TestBroker.USER, TestBroker.PASSWORD, ConnectOptions.defaults()));
    }

    @AfterAll
    static void stop() {
        if (connection != null) {
            connection.close();
        }
        for (GenericContainer<?> broker : new GenericContainer<?>[] {brokerA, brokerB}) {
            if (broker != null) {
                broker.stop();
            }
        }
        if (network != null) {
            network.close();
        }
    }

    private static OutboundMessage text(String text) {
        return OutboundMessage.of(MessageBody.of(text.getBytes(StandardCharsets.UTF_8)));
    }

    private static <T> T eventually(Supplier<T> read, Predicate<T> done) {
        long until = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        T value = read.get();
        while (!done.test(value) && System.nanoTime() < until) {
            try {
                Thread.sleep(500);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
            value = read.get();
        }
        return value;
    }

    @Test
    void bothBrokersServeAndEachIsAMemberOfItsOwn() {
        Partial<List<NodeDescription>> described = connection.nodes().describe(Scope.whole());
        Partial<List<ClusterMember>> members = connection.nodes().members(Scope.whole());

        assertThat(described.isComplete()).isTrue();
        assertThat(described.value()).extracting(d -> d.membership().serving()).containsOnly(Serving.ACTIVE);
        assertThat(described.value()).extracting(NodeDescription::nativeId).containsExactly("broker-a", "broker-b");
        assertThat(members.value()).extracting(ClusterMember::nativeId).containsExactly("broker-a", "broker-b");
        assertThat(described.value()).allSatisfy(node -> {
            assertThat(node.attributes().raw(ActiveMqKinds.PERSISTENT)).isPresent();
            assertThat(String.valueOf(node.attributes()
                            .raw(ActiveMqKinds.TRANSPORT_CONNECTORS)
                            .orElseThrow()))
                    .contains("tcp://")
                    .doesNotContain("?");
        });
    }

    private static List<Resource> queues(String pattern) {
        return connection
                .resources()
                .read(List.of(ResourceQuery.of(ActiveMqKinds.QUEUE).named(pattern)))
                .value()
                .getFirst()
                .items();
    }

    @Test
    void aWholeListingPlacesEachQueueOnItsBrokerAndAPurgeScopedToOneReachesOnlyIt() {
        ResourceId onA = ResourceId.of("activemq.queue", "network.only-a");
        ResourceId onB = ResourceId.of("activemq.queue", "network.only-b");
        connection.messages().send(SendTarget.subscription(onA), Scope.node(A), text("a"));
        connection.messages().send(SendTarget.subscription(onB), Scope.node(B), text("b"));

        List<Resource> rows = eventually(() -> queues("network.only-*"), r -> r.size() == 2);

        assertThat(rows)
                .extracting(r -> r.id().name() + "@" + r.placements().getFirst().node())
                .containsExactlyInAnyOrder("network.only-a@broker-a", "network.only-b@broker-b");

        Partial<OperationResult> purged =
                connection.operations().execute(onB, Operation.purge(), Scope.node(B), Precondition.none());

        assertThat(purged.outcomes()).containsOnlyKeys(B);
        assertThat(purged.value().affected()).hasValue(1);
        assertThat(connection
                        .messages()
                        .count(onA, Scope.node(A), Optional.empty())
                        .value()
                        .count())
                .isEqualTo(Count.exact(1));
    }

    @Test
    void theNetworkConnectorsBridgeIsAListedLinkToTheOtherBroker() {
        ResourceQuery bridges = ResourceQuery.of(ActiveMqKinds.NETWORK_BRIDGE);
        List<Resource> onA = eventually(
                () -> connection
                        .resources()
                        .read(List.of(bridges.in(Scope.node(A))))
                        .value()
                        .getFirst()
                        .items(),
                rows -> !rows.isEmpty());

        assertThat(onA).hasSize(1);
        Resource bridge = onA.getFirst();
        assertThat(bridge.id()).isEqualTo(ResourceId.of("activemq.network-bridge", "a-to-b", "broker-b"));
        assertThat(bridge.attributes().get(StandardAttributes.ROUTE_CLASS)).contains(RouteClass.LINK);
        assertThat(bridge.attributes().get(StandardAttributes.ROUTE_TARGET))
                .hasValueSatisfying(t -> assertThat(t)
                        .isInstanceOfSatisfying(
                                RouteEndpoint.Remote.class,
                                r -> assertThat(r.name()).isEqualTo("broker-b")));
        assertThat(bridge.attributes().raw(ActiveMqKinds.NETWORK_CONNECTOR)).contains("a-to-b");
        assertThat(bridge.placements().getFirst().node()).isEqualTo(A);
    }

    @Test
    void aMessageDeadLetteredOnABrokerCanBeRetriedFromActiveMqDlqAlthoughItsFlagWasNeverRead() {
        ResourceId orders = ResourceId.of("activemq.queue", "network.dlq-source");
        ResourceId dlq = ResourceId.of("activemq.queue", "ActiveMQ.DLQ");
        connection.messages().send(SendTarget.subscription(orders), Scope.node(B), text("poison"));
        try (Receiver receiver =
                connection.transport().orElseThrow().receiver(orders, Scope.node(B), ReceiverOptions.consume())) {
            List<Message> got = receiver.receive(1, Duration.ofSeconds(15));
            assertThat(got).hasSize(1);
            receiver.settle(got.getFirst(), new Disposition.Reject(Optional.empty()));
        }
        eventually(() -> queues("ActiveMQ.DLQ"), rows -> !rows.isEmpty());

        Partial<BulkOutcome> retried = connection
                .messages()
                .bulk(dlq, Scope.node(B), new Selection.All(Optional.empty()), new MessageAction.Retry());

        assertThat(retried.value().done()).isEqualTo(1);
        assertThat(eventually(
                        () -> connection
                                .messages()
                                .count(orders, Scope.node(B), Optional.empty())
                                .value()
                                .count(),
                        count -> count.equals(Count.exact(1))))
                .isEqualTo(Count.exact(1));
    }
}
