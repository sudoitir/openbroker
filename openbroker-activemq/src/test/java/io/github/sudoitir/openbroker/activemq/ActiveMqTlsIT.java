package io.github.sudoitir.openbroker.activemq;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.sudoitir.openbroker.BrokerDrivers;
import io.github.sudoitir.openbroker.ClusterConnection;
import io.github.sudoitir.openbroker.ConnectOptions;
import io.github.sudoitir.openbroker.ConnectRequest;
import io.github.sudoitir.openbroker.Endpoint;
import io.github.sudoitir.openbroker.NodeId;
import io.github.sudoitir.openbroker.NodeSpec;
import io.github.sudoitir.openbroker.Plane;
import io.github.sudoitir.openbroker.TlsMaterial;
import io.github.sudoitir.openbroker.TlsProvider;
import io.github.sudoitir.openbroker.messaging.MessageBody;
import io.github.sudoitir.openbroker.messaging.OutboundMessage;
import io.github.sudoitir.openbroker.messaging.SendTarget;
import io.github.sudoitir.openbroker.model.ResourceId;
import io.github.sudoitir.openbroker.model.ResourcePath;
import io.github.sudoitir.openbroker.model.Scope;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.UUID;
import javax.net.ssl.SSLContext;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;

/**
 * The OpenWire TLS connector: a certificate for another host is refused, and verification is off only where the
 * caller's TLS material says so. The broker's certificate names {@code localhost} and {@code 127.0.0.1}; the test host
 * also answers on {@code 127.0.0.2}, which it does not name.
 */
class ActiveMqTlsIT {

    private static final String UNNAMED_HOST = "127.0.0.2";

    private static TestPki pki;
    private static GenericContainer<?> broker;
    private static BrokerDrivers drivers;

    @BeforeAll
    static void start() {
        pki = new TestPki();
        broker = TestBroker.container(pki);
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

    private static ConnectRequest tlsTo(String host, boolean hostnameVerification) {
        return tlsTo(host, TestBroker.material(pki, "test", hostnameVerification));
    }

    private static ConnectRequest tlsTo(String host, TlsMaterial material) {
        NodeSpec node = new NodeSpec(
                NodeId.of("primary"),
                List.of(Endpoint.of(
                        Plane.DATA,
                        ActiveMqOptions.OPENWIRE,
                        "ssl://" + host + ":" + broker.getMappedPort(TestBroker.OPENWIRE_TLS))));
        return TestBroker.request(
                List.of(node),
                TestBroker.USER,
                TestBroker.PASSWORD,
                ConnectOptions.defaults().withTls(TlsProvider.of(material)));
    }

    private static void send(ClusterConnection connection) {
        ResourceId queue = new ResourceId(ActiveMqKinds.QUEUE, ResourcePath.of("tck.tls." + UUID.randomUUID()));
        connection
                .messages()
                .send(
                        SendTarget.subscription(queue),
                        Scope.whole(),
                        OutboundMessage.of(MessageBody.of("over tls".getBytes(StandardCharsets.UTF_8))));
    }

    @Test
    void aTrustedCertificateForTheNamedHostIsAccepted() {
        try (ClusterConnection connection = drivers.connect(tlsTo(broker.getHost(), true))) {
            send(connection);
        }
    }

    @Test
    void aHostTheCertificateDoesNotNameIsRefusedWhenVerificationIsOn() {
        assertThatThrownBy(() -> {
                    try (ClusterConnection connection = drivers.connect(tlsTo(UNNAMED_HOST, true))) {
                        send(connection);
                    }
                })
                .isNotNull();
    }

    @Test
    void anAuthorityTheMaterialDoesNotTrustIsRefusedEvenWithoutHostNameVerification() throws Exception {
        TlsMaterial untrusting = new TlsMaterial("untrusting", SSLContext.getDefault(), false, List.of(), List.of());
        assertThatThrownBy(() -> {
                    try (ClusterConnection connection = drivers.connect(tlsTo(broker.getHost(), untrusting))) {
                        send(connection);
                    }
                })
                .isNotNull();
    }

    @Test
    void aHostTheCertificateDoesNotNameIsAcceptedOnlyWhenTheMaterialTurnsVerificationOff() {
        try (ClusterConnection connection = drivers.connect(tlsTo(UNNAMED_HOST, false))) {
            send(connection);
        }
    }
}
