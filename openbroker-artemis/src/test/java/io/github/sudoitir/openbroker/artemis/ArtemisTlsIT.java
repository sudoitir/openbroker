package io.github.sudoitir.openbroker.artemis;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;

import io.github.sudoitir.openbroker.BrokerDrivers;
import io.github.sudoitir.openbroker.BrokerException;
import io.github.sudoitir.openbroker.ClusterConnection;
import io.github.sudoitir.openbroker.ErrorReasons;
import io.github.sudoitir.openbroker.TlsMaterial;
import io.github.sudoitir.openbroker.messaging.MessageBody;
import io.github.sudoitir.openbroker.messaging.OutboundMessage;
import io.github.sudoitir.openbroker.messaging.SendTarget;
import io.github.sudoitir.openbroker.messaging.Sender;
import io.github.sudoitir.openbroker.messaging.SenderOptions;
import io.github.sudoitir.openbroker.messaging.Transport;
import io.github.sudoitir.openbroker.model.Attributes;
import io.github.sudoitir.openbroker.model.ResourceId;
import io.github.sudoitir.openbroker.model.ResourcePath;
import io.github.sudoitir.openbroker.model.Scope;
import io.github.sudoitir.openbroker.model.StandardAttributes;
import io.github.sudoitir.openbroker.notification.BrokerEvent;
import io.github.sudoitir.openbroker.notification.Gap;
import io.github.sudoitir.openbroker.notification.NotificationListener;
import io.github.sudoitir.openbroker.notification.Notifications;
import io.github.sudoitir.openbroker.operation.Operation;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import javax.net.ssl.SSLContext;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

/**
 * The Core TLS acceptor: a certificate for another host is refused, and verification is off only where the caller's
 * TLS material says so. The broker's certificate names {@code localhost} and {@code 127.0.0.1}; the test host also
 * answers on {@code 127.0.0.2}, which it does not name. Each refusal here differs from an accepted case in one thing: the
 * host, the verification, the trust or the client's certificate.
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
        TlsMaterial trusted = material(TestBroker.clientContext(), true);
        assertThatCode(() -> send(BROKER.getHost(), trusted)).doesNotThrowAnyException();
    }

    @Test
    void aHostTheCertificateDoesNotNameIsRefusedWhenVerificationIsOn() {
        TlsMaterial verifying = material(TestBroker.clientContext(), true);
        assertRefusedByTls(UNNAMED_HOST, verifying);
    }

    @Test
    void aHostTheCertificateDoesNotNameIsAcceptedOnlyWhenTheMaterialTurnsVerificationOff() {
        TlsMaterial lenient = material(TestBroker.clientContext(), false);
        assertThatCode(() -> send(UNNAMED_HOST, lenient)).doesNotThrowAnyException();
    }

    @Test
    void anAuthorityTheMaterialDoesNotTrustIsRefusedEvenWithoutHostNameVerification() {
        TlsMaterial untrusting = material(TestBroker.clientContext(false), false);
        assertRefusedByTls(BROKER.getHost(), untrusting);
    }

    @Test
    void aClientWithoutTheCertificateTheBrokerAsksForIsRefusedByTls() {
        assertRefusedByTls(BROKER.getHost(), material(TestBroker.anonymousContext(), true));
    }

    @Test
    void aSecondCallWhileTheEndpointIsLeftAloneStillSaysThatTlsFailed() {
        TlsMaterial untrusting = material(TestBroker.clientContext(false), true);
        SendTarget target = SendTarget.subscription(new ResourceId(ArtemisKinds.QUEUE, ResourcePath.of("DLQ")));
        try (BrokerDrivers drivers = BrokerDrivers.of(List.of(new ArtemisDriver()));
                ClusterConnection secure =
                        drivers.connect(TestBroker.mutualTls(BROKER, BROKER.getHost(), untrusting))) {
            Transport transport = secure.transport().orElseThrow();
            for (int call = 0; call < 2; call++) {
                assertThatExceptionOfType(BrokerException.class)
                        .isThrownBy(() -> transport
                                .sender(target, Scope.whole(), SenderOptions.defaults())
                                .close())
                        .satisfies(e -> assertThat(e.reason()).isEqualTo(ErrorReasons.TLS_HANDSHAKE_FAILED));
            }
        }
    }

    @Test
    void theNotificationStreamSaysThatTlsFailed() throws Exception {
        try (BrokerDrivers drivers = BrokerDrivers.of(List.of(new ArtemisDriver()));
                ClusterConnection secure = drivers.connect(TestBroker.mutualTls(
                        BROKER, BROKER.getHost(), material(TestBroker.clientContext(false), true)))) {
            Notifications notifications = secure.notifications().orElseThrow();
            try (var _ = notifications.subscribe(Scope.whole(), new NotificationListener() {
                @Override
                public void onEvent(BrokerEvent event) {
                    // Nothing arrives on a connection that never opens.
                }

                @Override
                public void onGap(Gap gap) {
                    // As above.
                }
            })) {
                Optional<BrokerException> failure = Optional.empty();
                long until = System.nanoTime() + Duration.ofSeconds(30).toNanos();
                while (failure.isEmpty() && System.nanoTime() < until) {
                    Thread.sleep(50);
                    failure = notifications.state().values().stream()
                            .flatMap(state -> state.lastFailure().stream())
                            .findFirst();
                }
                assertThat(failure.orElseThrow().reason()).isEqualTo(ErrorReasons.TLS_HANDSHAKE_FAILED);
            }
        }
    }

    private static void assertRefusedByTls(String host, TlsMaterial material) {
        assertThatExceptionOfType(BrokerException.class)
                .isThrownBy(() -> send(host, material))
                .satisfies(e -> assertThat(e.reason()).isEqualTo(ErrorReasons.TLS_HANDSHAKE_FAILED));
    }
}
