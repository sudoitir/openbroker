package io.github.sudoitir.openbroker.activemq;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.assumeFalse;

import io.github.sudoitir.openbroker.BrokerDrivers;
import io.github.sudoitir.openbroker.ClusterConnection;
import io.github.sudoitir.openbroker.ConnectOptions;
import io.github.sudoitir.openbroker.ConnectRequest;
import io.github.sudoitir.openbroker.Endpoint;
import io.github.sudoitir.openbroker.NodeId;
import io.github.sudoitir.openbroker.NodeSpec;
import io.github.sudoitir.openbroker.Plane;
import io.github.sudoitir.openbroker.access.AccessSnapshot;
import io.github.sudoitir.openbroker.access.Assessment;
import io.github.sudoitir.openbroker.access.Capability;
import io.github.sudoitir.openbroker.messaging.Disposition;
import io.github.sudoitir.openbroker.messaging.Message;
import io.github.sudoitir.openbroker.messaging.MessageBody;
import io.github.sudoitir.openbroker.messaging.OutboundMessage;
import io.github.sudoitir.openbroker.messaging.Receiver;
import io.github.sudoitir.openbroker.messaging.ReceiverOptions;
import io.github.sudoitir.openbroker.messaging.SendTarget;
import io.github.sudoitir.openbroker.model.ResourceId;
import io.github.sudoitir.openbroker.model.ResourcePath;
import io.github.sudoitir.openbroker.model.Scope;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;

/**
 * A console the driver cannot use must say why, with the remedy, and messaging must go on: no management endpoint
 * declared, a console that refuses the connection (the same to the driver as one bound to localhost), and an account
 * the console refuses (6.x admits only {@code admins} to Jolokia).
 */
class ActiveMqManagementLockedIT {

    private static GenericContainer<?> broker;
    private static BrokerDrivers drivers;

    @BeforeAll
    static void start() {
        broker = TestBroker.container(new TestPki());
        broker.start();
        drivers = BrokerDrivers.of(List.of(new ActiveMqDriver()));
    }

    @AfterAll
    static void stop() {
        if (drivers != null) {
            drivers.close();
        }
        if (broker != null) {
            broker.stop();
        }
    }

    @Test
    void noManagementEndpointIsUnavailableWithTheConsoleRemedyAndMessagingWorks() {
        assertManagementLocked(TestBroker.dataOnly(broker, TestBroker.USER, TestBroker.PASSWORD));
    }

    @Test
    void aConsoleThatRefusesTheConnectionIsUnavailableWithTheConsoleRemedyAndMessagingWorks() throws Exception {
        int closedPort;
        try (ServerSocket socket = new ServerSocket(0)) {
            closedPort = socket.getLocalPort();
        }
        NodeSpec node = new NodeSpec(
                NodeId.of("primary"),
                List.of(
                        Endpoint.of(
                                Plane.DATA,
                                ActiveMqOptions.OPENWIRE,
                                "tcp://" + broker.getHost() + ":" + broker.getMappedPort(TestBroker.OPENWIRE)),
                        Endpoint.of(
                                Plane.MANAGEMENT,
                                ActiveMqOptions.JOLOKIA,
                                "http://127.0.0.1:" + closedPort + "/api/jolokia")));

        assertManagementLocked(
                TestBroker.request(List.of(node), TestBroker.USER, TestBroker.PASSWORD, ConnectOptions.defaults()));
    }

    @Test
    void anAccountOutsideTheAdminsGroupIsUnavailableWithTheAdminRoleRemedyAndMessagingWorks() {
        assumeFalse(TestBroker.isFive(TestBroker.image()), "5.x admits every console account to Jolokia");

        Assessment read = assertManagementLocked(
                TestBroker.request(broker, TestBroker.RESTRICTED_USER, TestBroker.RESTRICTED_PASSWORD));

        assertThat(read.remedy()).contains(ActiveMqRemedies.JOLOKIA_ADMIN_ROLE);
    }

    /** Management is unavailable with a remedy; the data capabilities are not, and a message goes through. */
    private static Assessment assertManagementLocked(ConnectRequest request) {
        try (ClusterConnection connection = drivers.connect(request)) {
            AccessSnapshot snapshot = connection.access().probe();

            Assessment read = snapshot.of(Capability.MANAGEMENT_READ);
            assertThat(read.status()).isEqualTo(Assessment.Status.UNAVAILABLE);
            assertThat(read.remedy()).isPresent();
            assertThat(snapshot.of(Capability.MANAGEMENT_WRITE).status()).isEqualTo(Assessment.Status.UNAVAILABLE);
            assertThat(snapshot.of(Capability.SEND).status()).isEqualTo(Assessment.Status.AVAILABLE);
            assertThat(snapshot.of(Capability.RECEIVE).status()).isEqualTo(Assessment.Status.AVAILABLE);

            ResourceId queue = new ResourceId(ActiveMqKinds.QUEUE, ResourcePath.of("tck.locked." + UUID.randomUUID()));
            connection
                    .messages()
                    .send(
                            SendTarget.subscription(queue),
                            Scope.whole(),
                            OutboundMessage.of(MessageBody.of("still moving".getBytes(StandardCharsets.UTF_8))));
            try (Receiver receiver =
                    connection.transport().orElseThrow().receiver(queue, Scope.whole(), ReceiverOptions.consume())) {
                List<Message> got = new ArrayList<>();
                long until = System.nanoTime() + Duration.ofSeconds(15).toNanos();
                while (got.isEmpty() && System.nanoTime() < until) {
                    got.addAll(receiver.receive(1, Duration.ofMillis(500)));
                }
                assertThat(got).hasSize(1);
                receiver.settle(got.getFirst(), Disposition.accept());
            }
            return read;
        }
    }
}
