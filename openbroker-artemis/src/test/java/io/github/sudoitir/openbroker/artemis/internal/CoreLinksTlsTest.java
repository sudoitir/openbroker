package io.github.sudoitir.openbroker.artemis.internal;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowableOfType;

import io.github.sudoitir.openbroker.BrokerException;
import io.github.sudoitir.openbroker.ClusterSpec;
import io.github.sudoitir.openbroker.ConnectOptions;
import io.github.sudoitir.openbroker.CredentialSource;
import io.github.sudoitir.openbroker.Endpoint;
import io.github.sudoitir.openbroker.ErrorReasons;
import io.github.sudoitir.openbroker.NodeId;
import io.github.sudoitir.openbroker.NodeSpec;
import io.github.sudoitir.openbroker.Plane;
import io.github.sudoitir.openbroker.Status;
import io.github.sudoitir.openbroker.Timeouts;
import io.github.sudoitir.openbroker.TlsMaterial;
import io.github.sudoitir.openbroker.TlsProvider;
import io.github.sudoitir.openbroker.artemis.internal.CoreLinks.LinkSettings;
import io.github.sudoitir.openbroker.spi.DriverContext;
import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.function.Supplier;
import javax.net.ssl.SSLContext;
import org.junit.jupiter.api.Test;

/** An endpoint that fails the TLS handshake is reported as that, on the first call and while it is left alone. */
class CoreLinksTlsTest {

    private static final NodeId NODE = NodeId.of("n1");

    @Test
    void aFailedHandshakeIsNamedOnTheFirstCallAndWhileTheEndpointRests() throws Exception {
        try (ServerSocket server = new ServerSocket(0, 50, InetAddress.getLoopbackAddress())) {
            Thread.ofVirtual().start(() -> answerInPlainText(server));
            Cluster cluster = cluster(server.getLocalPort());
            try (CoreLinks links = new CoreLinks(cluster)) {
                BrokerException first = refusal(links, cluster);
                BrokerException second = refusal(links, cluster);

                assertThat(first.status()).isEqualTo(Status.UNAVAILABLE);
                assertThat(first.getMessage()).startsWith(Errors.TLS_MESSAGE);
                assertThat(first.reason()).isEqualTo(Errors.tls(NODE, "", null).reason());
                assertThat(second.reason()).isEqualTo(first.reason());
                assertThat(second.getMessage()).contains("It is tried again from");
            }
        }
    }

    @Test
    void anAddressWhereNothingListensIsNeverCalledATlsFailure() throws Exception {
        int port;
        try (ServerSocket closed = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
            port = closed.getLocalPort();
        }
        Cluster cluster = cluster(port);
        try (CoreLinks links = new CoreLinks(cluster)) {
            BrokerException first = refusal(links, cluster);
            BrokerException second = refusal(links, cluster);

            assertThat(first.reason()).isEqualTo(ErrorReasons.UNREACHABLE);
            assertThat(second.reason()).isEqualTo(ErrorReasons.UNREACHABLE);
            assertThat(second.getMessage()).contains("did not answer a moment ago");
        }
    }

    private static BrokerException refusal(CoreLinks links, Cluster cluster) {
        return catchThrowableOfType(
                BrokerException.class, () -> links.lease(cluster.node(NODE), LinkSettings.operator(true), false, true));
    }

    private static void answerInPlainText(ServerSocket server) {
        while (!server.isClosed()) {
            try (Socket socket = server.accept()) {
                socket.getOutputStream().write("HTTP/1.1 400 Bad Request\r\n\r\n".getBytes(StandardCharsets.US_ASCII));
                socket.getInputStream().read(new byte[4096]);
            } catch (IOException _) {
                // The client hung up, or the test closed the server.
            }
        }
    }

    private static Cluster cluster(int port) throws Exception {
        TlsMaterial material = new TlsMaterial("t", SSLContext.getDefault(), true, List.of(), List.of());
        ConnectOptions options = ConnectOptions.defaults()
                .withTimeouts(Timeouts.fixed(Duration.ofSeconds(2), Duration.ofSeconds(2)))
                .withTls(TlsProvider.of(material));
        DriverContext context = new DriverContext() {
            @Override
            public ConnectOptions options() {
                return options;
            }

            @Override
            public <T extends AutoCloseable> T shared(String key, Class<T> type, Supplier<T> factory) {
                return factory.get();
            }

            @Override
            public void evict(String key) {
                // This connection shares nothing, so there is nothing to forget.
            }
        };
        NodeSpec node = new NodeSpec(NODE, List.of(Endpoint.of(Plane.DATA, "core", "tcp://127.0.0.1:" + port)));
        return new Cluster(new ClusterSpec(List.of(node), List.of(), Map.of()), CredentialSource.none(), context);
    }
}
