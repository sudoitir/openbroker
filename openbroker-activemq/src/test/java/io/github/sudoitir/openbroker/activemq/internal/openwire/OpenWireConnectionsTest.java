package io.github.sudoitir.openbroker.activemq.internal.openwire;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.sudoitir.openbroker.BrokerException;
import io.github.sudoitir.openbroker.ConnectOptions;
import io.github.sudoitir.openbroker.CredentialSource;
import io.github.sudoitir.openbroker.Credentials;
import io.github.sudoitir.openbroker.Dispatch;
import io.github.sudoitir.openbroker.NodeId;
import io.github.sudoitir.openbroker.Status;
import io.github.sudoitir.openbroker.TlsMaterial;
import io.github.sudoitir.openbroker.activemq.internal.NodeHandle;
import java.net.ServerSocket;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import javax.net.ssl.SSLContext;
import org.apache.activemq.ActiveMQConnectionFactory;
import org.apache.activemq.RedeliveryPolicy;
import org.junit.jupiter.api.Test;

class OpenWireConnectionsTest {

    private static ActiveMQConnectionFactory factory(String address, int prefetch) {
        return OpenWireConnections.factory(
                Endpoints.parse(address), Optional.empty(), ConnectOptions.defaults(), prefetch);
    }

    @Test
    void noPackageIsTrustedSoAnObjectBodyIsNeverDeserialized() {
        ActiveMQConnectionFactory factory = factory("tcp://localhost:61616", 1);
        assertThat(factory.getTrustedPackages()).isEmpty();
        assertThat(factory.isTrustAllPackages()).isFalse();
    }

    @Test
    void theClientNeverGivesUpOnAMessageOfItsOwnAccord() {
        RedeliveryPolicy policy = factory("tcp://localhost:61616", 1).getRedeliveryPolicy();
        assertThat(policy.getMaximumRedeliveries()).isEqualTo(RedeliveryPolicy.NO_MAXIMUM_REDELIVERIES);
        assertThat(policy.getInitialRedeliveryDelay()).isZero();
    }

    @Test
    void thePrefetchIsTheOneAsked() {
        assertThat(factory("tcp://localhost:61616", 0).getPrefetchPolicy().getQueuePrefetch())
                .isZero();
        assertThat(factory("tcp://localhost:61616", 7).getPrefetchPolicy().getQueuePrefetch())
                .isEqualTo(7);
    }

    @Test
    void theUriCarriesNoReconnectionOrFailover() throws Exception {
        TlsMaterial off = new TlsMaterial("m", SSLContext.getDefault(), false, List.of(), List.of());
        String uri = OpenWireConnections.uri(Endpoints.parse("ssl://h:61617"), Optional.of(off), Duration.ofSeconds(3));
        assertThat(uri)
                .isEqualTo("ssl://h:61617?connectionTimeout=3000&wireFormat.maxInactivityDuration=10000"
                        + "&wireFormat.maxInactivityDurationInitalDelay=10000&socket.verifyHostName=false");
        assertThat(OpenWireConnections.uri(Endpoints.parse("tcp://h:61616"), Optional.empty(), Duration.ofSeconds(3)))
                .doesNotContain("failover")
                .doesNotContain("verifyHostName");
    }

    @Test
    void aDialToAClosedPortFailsAtOnceAsNotSentAndAsksForTheAccountEachTime() throws Exception {
        int port;
        try (ServerSocket free = new ServerSocket(0)) {
            port = free.getLocalPort();
        }
        AtomicInteger asked = new AtomicInteger();
        CredentialSource source = plane -> {
            asked.incrementAndGet();
            return Credentials.usernamePassword("u", "p");
        };
        NodeHandle node = new NodeHandle(NodeId.of("n1"), Optional.empty(), "tcp://127.0.0.1:" + port);
        for (int i = 0; i < 2; i++) {
            Instant start = Instant.now();
            assertThatThrownBy(() -> OpenWireConnections.dial(node, source, ConnectOptions.defaults(), 1))
                    .isInstanceOfSatisfying(BrokerException.class, e -> {
                        assertThat(e.status()).isEqualTo(Status.UNAVAILABLE);
                        assertThat(e.dispatch()).isEqualTo(Dispatch.NOT_SENT);
                    });
            assertThat(Duration.between(start, Instant.now())).isLessThan(Duration.ofSeconds(8));
        }
        assertThat(asked).hasValue(2);
    }

    @Test
    void aBearerTokenIsRefused() {
        CredentialSource source = plane -> Credentials.bearerToken("t", Instant.MAX);
        NodeHandle node = new NodeHandle(NodeId.of("n1"), Optional.empty(), "tcp://127.0.0.1:1");
        assertThatThrownBy(() -> OpenWireConnections.dial(node, source, ConnectOptions.defaults(), 1))
                .isInstanceOfSatisfying(
                        BrokerException.class, e -> assertThat(e.status()).isEqualTo(Status.INVALID_ARGUMENT));
    }
}
