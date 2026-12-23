package io.github.sudoitir.openbroker.artemis.internal;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.sudoitir.openbroker.TlsMaterial;
import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.security.KeyStore;
import java.time.Duration;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLException;
import javax.net.ssl.TrustManagerFactory;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Only a handshake that fails is called one: every other way not to connect stays what it was. */
class TlsProbeTest {

    private static final Duration TIMEOUT = Duration.ofMillis(500);

    private interface Peer {
        void serve(Socket socket) throws IOException, InterruptedException;
    }

    private static Optional<SSLException> probe(String endpoint) throws Exception {
        return TlsProbe.failure(
                endpoint, new TlsMaterial("t", SSLContext.getDefault(), true, List.of(), List.of()), TIMEOUT);
    }

    private static Optional<SSLException> probe(Peer peer) throws Exception {
        try (ServerSocket server = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
            Thread.ofVirtual().start(() -> {
                try (Socket socket = server.accept()) {
                    peer.serve(socket);
                } catch (IOException _) {
                    // The probe hung up first.
                } catch (InterruptedException _) {
                    Thread.currentThread().interrupt();
                }
            });
            return probe("tcp://127.0.0.1:" + server.getLocalPort());
        }
    }

    @Test
    void aPeerThatDoesNotSpeakTlsIsAFailedHandshake() throws Exception {
        assertThat(probe(socket -> {
                    socket.getOutputStream()
                            .write("HTTP/1.1 400 Bad Request\r\n\r\n".getBytes(StandardCharsets.US_ASCII));
                    socket.getInputStream().readAllBytes();
                }))
                .isPresent();
    }

    @Test
    void aPeerThatHangsUpSaysNothingAboutTls() throws Exception {
        assertThat(probe(socket -> socket.getInputStream().read(new byte[4096])))
                .isEmpty();
    }

    @Test
    void aPeerThatNeverAnswersSaysNothingAboutTls() throws Exception {
        assertThat(probe(socket -> Thread.sleep(TIMEOUT.multipliedBy(3)))).isEmpty();
    }

    @Test
    void aPeerThatAcceptsTheHandshakeSaysNothingAboutTls(@TempDir Path directory) throws Exception {
        SSLContext context = selfSigned(directory.resolve("peer.p12"));
        TlsMaterial trusting = new TlsMaterial("t", context, false, List.of(), List.of());
        try (ServerSocket server =
                context.getServerSocketFactory().createServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
            Thread.ofVirtual().start(() -> {
                try (Socket socket = server.accept()) {
                    socket.getInputStream().readAllBytes();
                } catch (IOException _) {
                    // The probe hung up.
                }
            });

            assertThat(TlsProbe.failure("tcp://127.0.0.1:" + server.getLocalPort(), trusting, TIMEOUT))
                    .isEmpty();
        }
    }

    /** One certificate, made now, that the context both shows and trusts. */
    private static SSLContext selfSigned(Path file) throws Exception {
        String password = UUID.randomUUID().toString();
        Process keytool = new ProcessBuilder(
                        Path.of(System.getProperty("java.home"), "bin", "keytool")
                                .toString(),
                        "-genkeypair",
                        "-alias",
                        "peer",
                        "-keyalg",
                        "EC",
                        "-dname",
                        "CN=peer",
                        "-storetype",
                        "PKCS12",
                        "-keystore",
                        file.toString(),
                        "-storepass",
                        password)
                .redirectErrorStream(true)
                .redirectOutput(ProcessBuilder.Redirect.DISCARD)
                .start();
        assertThat(keytool.waitFor()).isZero();
        KeyStore store = KeyStore.getInstance(file.toFile(), password.toCharArray());
        KeyManagerFactory keys = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
        keys.init(store, password.toCharArray());
        KeyStore authorities = KeyStore.getInstance("PKCS12");
        authorities.load(null, null);
        authorities.setCertificateEntry("peer", store.getCertificate("peer"));
        TrustManagerFactory trust = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
        trust.init(authorities);
        SSLContext context = SSLContext.getInstance("TLS");
        context.init(keys.getKeyManagers(), trust.getTrustManagers(), null);
        return context;
    }

    @Test
    void anAddressWhereNothingListensSaysNothingAboutTls() throws Exception {
        int port;
        try (ServerSocket closed = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
            port = closed.getLocalPort();
        }
        assertThat(probe("tcp://127.0.0.1:" + port)).isEmpty();
    }

    @Test
    void theHandshakeOffersOnlyTheProtocolsAndCipherSuitesOfTheMaterial() throws Exception {
        AtomicReference<String> hello = new AtomicReference<>("");
        try (ServerSocket server = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
            Thread peer = Thread.ofVirtual().start(() -> {
                try (Socket socket = server.accept()) {
                    byte[] sent = socket.getInputStream().readNBytes(5);
                    int length = ((sent[3] & 0xff) << 8) | (sent[4] & 0xff);
                    hello.set(HexFormat.of().formatHex(socket.getInputStream().readNBytes(length)));
                } catch (IOException _) {
                    // The probe hung up first.
                }
            });
            TlsMaterial narrow = new TlsMaterial(
                    "t",
                    SSLContext.getDefault(),
                    false,
                    List.of("TLSv1.2"),
                    List.of("TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384"));
            TlsProbe.failure("127.0.0.1:" + server.getLocalPort(), narrow, TIMEOUT);
            peer.join();
        }

        // c030 is the suite given; 1301 and 1302 are those of TLS 1.3, which this material does not allow.
        assertThat(hello.get()).contains("c030").doesNotContain("13021301");
    }

    @Test
    void anAddressThatIsNotOneHostAndPortIsNotProbed() throws Exception {
        assertThat(probe("(tcp://a:1,tcp://b:2)")).isEmpty();
        assertThat(probe("tcp://a")).isEmpty();
        assertThat(probe("tcp://not a host:1")).isEmpty();
    }
}
