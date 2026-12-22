package io.github.sudoitir.openbroker.artemis;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.sudoitir.openbroker.BrokerDrivers;
import io.github.sudoitir.openbroker.BrokerException;
import io.github.sudoitir.openbroker.ClusterConnection;
import io.github.sudoitir.openbroker.TlsMaterial;
import io.github.sudoitir.openbroker.messaging.MessageBody;
import io.github.sudoitir.openbroker.messaging.OutboundMessage;
import io.github.sudoitir.openbroker.messaging.SendTarget;
import io.github.sudoitir.openbroker.messaging.Sender;
import io.github.sudoitir.openbroker.messaging.SenderOptions;
import io.github.sudoitir.openbroker.model.Attributes;
import io.github.sudoitir.openbroker.model.ResourceId;
import io.github.sudoitir.openbroker.model.ResourcePath;
import io.github.sudoitir.openbroker.model.Scope;
import io.github.sudoitir.openbroker.model.StandardAttributes;
import io.github.sudoitir.openbroker.operation.Operation;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.UUID;
import javax.net.ssl.SSLContext;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

/**
 * The Core TLS acceptor: a certificate for another host is refused, and verification is off only where the caller's
 * TLS material says so. The broker's certificate names {@code localhost} and {@code 127.0.0.1}; the test host also
 * answers on {@code 127.0.0.2}, which it does not name. The Core client reports a failed handshake only as not connected,
 * so each refusal here differs from an accepted case in one thing: the host, the verification or the trust.
 */
@Testcontainers
class ArtemisTlsIT {

    private static final String UNNAMED_HOST = "127.0.0.2";

    @Container
    static final GenericContainer<?> BROKER = TestBroker.container();

    private static TlsMaterial material(SSLContext context, boolean hostnameVerification) {
        return new TlsMaterial("tls-" + UUID.randomUUID(), context, hostnameVerification, List.of(), List.of());
    }

    private static void send(String host, TlsMaterial material) {
        ResourceId queue = new ResourceId(ArtemisKinds.QUEUE, ResourcePath.of("tck.tls." + UUID.randomUUID()));
        try (BrokerDrivers drivers = BrokerDrivers.of(List.of(new ArtemisDriver()));
                ClusterConnection admin =
                        drivers.connect(TestBroker.request(BROKER, TestBroker.USER, TestBroker.PASSWORD));
                ClusterConnection secure = drivers.connect(TestBroker.mutualTls(BROKER, host, material))) {
            admin.operations()
                    .execute(
                            queue,
                            new Operation.Create(Attributes.builder()
                                    .put(StandardAttributes.DURABLE, true)
                                    .build()),
                            Scope.whole())
                    .orThrow();
            try (Sender sender = secure.transport()
                    .orElseThrow()
                    .sender(SendTarget.subscription(queue), Scope.whole(), SenderOptions.defaults())) {
                sender.send(OutboundMessage.of(MessageBody.of("over tls".getBytes(StandardCharsets.UTF_8))));
            } finally {
                admin.operations().execute(queue, new Operation.Delete(false, true), Scope.whole());
            }
        }
    }

    @Test
    void aTrustedCertificateForTheNamedHostIsAccepted() {
        send(BROKER.getHost(), material(TestBroker.clientContext(), true));
    }

    @Test
    void aHostTheCertificateDoesNotNameIsRefusedWhenVerificationIsOn() {
        TlsMaterial verifying = material(TestBroker.clientContext(), true);
        assertThatThrownBy(() -> send(UNNAMED_HOST, verifying)).isInstanceOf(BrokerException.class);
    }

    @Test
    void aHostTheCertificateDoesNotNameIsAcceptedOnlyWhenTheMaterialTurnsVerificationOff() {
        send(UNNAMED_HOST, material(TestBroker.clientContext(), false));
    }

    @Test
    void anAuthorityTheMaterialDoesNotTrustIsRefusedEvenWithoutHostNameVerification() {
        TlsMaterial untrusting = material(TestBroker.clientContext(false), false);
        assertThatThrownBy(() -> send(BROKER.getHost(), untrusting)).isInstanceOf(BrokerException.class);
    }
}
