package io.github.sudoitir.openbroker.rabbitmq;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.sudoitir.openbroker.BrokerDrivers;
import io.github.sudoitir.openbroker.BrokerException;
import io.github.sudoitir.openbroker.ClusterConnection;
import io.github.sudoitir.openbroker.ClusterSpec;
import io.github.sudoitir.openbroker.ConnectOptions;
import io.github.sudoitir.openbroker.ConnectRequest;
import io.github.sudoitir.openbroker.ConnectionReport;
import io.github.sudoitir.openbroker.CredentialSource;
import io.github.sudoitir.openbroker.Endpoint;
import io.github.sudoitir.openbroker.NodeId;
import io.github.sudoitir.openbroker.NodeSpec;
import io.github.sudoitir.openbroker.Plane;
import io.github.sudoitir.openbroker.Status;
import io.github.sudoitir.openbroker.TlsMaterial;
import io.github.sudoitir.openbroker.TlsProvider;
import io.github.sudoitir.openbroker.access.Assessment;
import io.github.sudoitir.openbroker.access.Capability;
import io.github.sudoitir.openbroker.messaging.MessageBody;
import io.github.sudoitir.openbroker.messaging.MessageHeaders;
import io.github.sudoitir.openbroker.messaging.OutboundMessage;
import io.github.sudoitir.openbroker.messaging.SendTarget;
import io.github.sudoitir.openbroker.messaging.Sender;
import io.github.sudoitir.openbroker.messaging.SenderOptions;
import io.github.sudoitir.openbroker.model.ResourceId;
import io.github.sudoitir.openbroker.model.Scope;
import io.github.sudoitir.openbroker.rabbitmq.admin.RabbitMqKinds;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import javax.net.ssl.SSLContext;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/** The driver over TLS: https for the management API and amqps for messages, against one node with TLS listeners. */
class RabbitMqTlsIT {

    /** The test host answers here too, and the broker's certificate does not name it. */
    private static final String UNNAMED_HOST = "127.0.0.2";

    private static TestPki pki;
    private static RabbitMqTestCluster cluster;
    private static BrokerDrivers drivers;

    @BeforeAll
    static void start() {
        pki = new TestPki();
        cluster = RabbitMqTestCluster.singleTls(pki);
        drivers = BrokerDrivers.of(List.of(new RabbitMqDriver()));
    }

    @AfterAll
    static void stop() {
        drivers.close();
        cluster.close();
    }

    private static ConnectRequest request(ConnectOptions options) {
        return new ConnectRequest(
                RabbitMqDriver.SYSTEM_ID, cluster.tlsSpec(), CredentialSource.of(cluster.credentials()), options);
    }

    private static ConnectOptions trusting() {
        return ConnectOptions.defaults().withTls(TlsProvider.of(TlsMaterial.of("pki", pki.context(false))));
    }

    @Test
    void verifyReachesTheClusterOverHttps() {
        ConnectionReport report = drivers.verify(request(trusting()));

        assertThat(report.nodes().failures()).isEmpty();
        assertThat(report.nodes().value()).hasSize(1);
        assertThat(report.access().of(Capability.MANAGEMENT_READ).status()).isEqualTo(Assessment.Status.AVAILABLE);
    }

    @Test
    void aMessageIsSentOverAmqps() {
        String name = "tls-" + UUID.randomUUID().toString().substring(0, 8);
        ResourceId queue = ResourceId.of(RabbitMqKinds.QUORUM_QUEUE.value(), "/", name);
        RabbitMq admin = RabbitMq.of(cluster, 0);
        admin.declareQueue("/", name, "quorum");
        try (ClusterConnection connection = drivers.connect(request(trusting()));
                Sender sender = connection
                        .transport()
                        .orElseThrow()
                        .sender(SendTarget.subscription(queue), Scope.whole(), SenderOptions.defaults())) {
            sender.send(new OutboundMessage(
                    MessageHeaders.empty(), Map.of(), MessageBody.of("secure".getBytes()), Map.of()));

            assertThat(RabbitMq.eventually(Duration.ofSeconds(60), () -> admin.messagesReady("/", name), n -> n == 1))
                    .isEqualTo(1);
        } finally {
            admin.deleteQueue("/", name);
        }
    }

    /** The node's TLS endpoints, the one of {@code plane} under a host its certificate does not name. */
    private static ConnectRequest toUnnamedHost(Plane plane, boolean hostnameVerification) {
        NodeSpec node = new NodeSpec(
                NodeId.of(RabbitMqTestCluster.nodeName(1)),
                List.of(
                        Endpoint.of(
                                Plane.MANAGEMENT,
                                RabbitMqOptions.HTTPS,
                                plane == Plane.MANAGEMENT
                                        ? unnamed(cluster.managementTlsUrl(0))
                                        : cluster.managementTlsUrl(0)),
                        Endpoint.of(
                                Plane.DATA,
                                RabbitMqOptions.AMQPS,
                                plane == Plane.DATA ? unnamed(cluster.amqpTlsAddress(0)) : cluster.amqpTlsAddress(0))));
        TlsMaterial material = new TlsMaterial(
                "unnamed-" + hostnameVerification, pki.context(false), hostnameVerification, List.of(), List.of());
        return new ConnectRequest(
                RabbitMqDriver.SYSTEM_ID,
                new ClusterSpec(List.of(node), List.of(), Map.of()),
                CredentialSource.of(cluster.credentials()),
                ConnectOptions.defaults().withTls(TlsProvider.of(material)));
    }

    private static String unnamed(String address) {
        String changed = address.replace("localhost", UNNAMED_HOST).replace("127.0.0.1", UNNAMED_HOST);
        assertThat(changed).contains(UNNAMED_HOST);
        return changed;
    }

    /** Opens a sender, which is what makes the driver open an AMQP connection. */
    private static void openAmqp(ConnectRequest request) {
        String name = "tls-" + UUID.randomUUID().toString().substring(0, 8);
        RabbitMq admin = RabbitMq.of(cluster, 0);
        admin.declareQueue("/", name, "quorum");
        ResourceId queue = ResourceId.of(RabbitMqKinds.QUORUM_QUEUE.value(), "/", name);
        try (ClusterConnection connection = drivers.connect(request);
                Sender sender = connection
                        .transport()
                        .orElseThrow()
                        .sender(SendTarget.subscription(queue), Scope.whole(), SenderOptions.defaults())) {
            sender.send(new OutboundMessage(
                    MessageHeaders.empty(), Map.of(), MessageBody.of("secure".getBytes()), Map.of()));
        } finally {
            admin.deleteQueue("/", name);
        }
    }

    @Test
    void amqpsRefusesAHostTheCertificateDoesNotNameUnlessTheMaterialTurnsVerificationOff() {
        ConnectRequest verifying = toUnnamedHost(Plane.DATA, true);
        assertThatThrownBy(() -> openAmqp(verifying)).isInstanceOf(BrokerException.class);

        openAmqp(toUnnamedHost(Plane.DATA, false));
    }

    /** The JDK's client cannot turn it off, so neither can the material. */
    @Test
    void httpsAlwaysRefusesAHostTheCertificateDoesNotName() {
        for (boolean verification : new boolean[] {true, false}) {
            ConnectRequest request = toUnnamedHost(Plane.MANAGEMENT, verification);
            assertThatThrownBy(() -> drivers.verify(request))
                    .isInstanceOf(BrokerException.class)
                    .hasMessageContaining(UNNAMED_HOST);
        }
    }

    @Test
    void anAuthorityTheMaterialDoesNotTrustIsRefusedEvenWithoutHostNameVerification() throws Exception {
        ConnectRequest request = request(ConnectOptions.defaults()
                .withTls(TlsProvider.of(
                        new TlsMaterial("untrusting", SSLContext.getDefault(), false, List.of(), List.of()))));

        assertThatThrownBy(() -> drivers.verify(request)).isInstanceOf(BrokerException.class);
        assertThatThrownBy(() -> openAmqp(request)).isInstanceOf(BrokerException.class);
    }

    @Test
    void anHttpsEndpointWithoutTlsMaterialIsRefused() {
        ConnectRequest request = request(ConnectOptions.defaults());
        assertThatThrownBy(() -> drivers.verify(request))
                .isInstanceOfSatisfying(
                        BrokerException.class, e -> assertThat(e.status()).isEqualTo(Status.INVALID_ARGUMENT));
    }
}
