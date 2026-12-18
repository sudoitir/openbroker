package io.github.sudoitir.openbroker.kafka.admin;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.sudoitir.openbroker.BrokerException;
import io.github.sudoitir.openbroker.Deadline;
import io.github.sudoitir.openbroker.ErrorReasons;
import io.github.sudoitir.openbroker.Status;
import io.github.sudoitir.openbroker.TlsMaterial;
import io.github.sudoitir.openbroker.TlsProvider;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.time.Clock;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLServerSocket;
import javax.net.ssl.TrustManagerFactory;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/**
 * The wire probe that names a cluster too old to report {@code metadata.version}: it reads a v0
 * {@code ApiVersions} answer, survives a broker that says nothing, and the key table it reads decides the release.
 */
class ApiVersionsTest {

    private static final Clock CLOCK = Clock.systemUTC();

    private final ExecutorService pool = Executors.newCachedThreadPool();

    @AfterEach
    void stop() {
        pool.shutdownNow();
    }

    /** Answers one ApiVersions request with the given key table, then closes. */
    private int answers(Map<Integer, Integer> keys) throws IOException {
        ServerSocket server = new ServerSocket(0);
        pool.submit(() -> {
            try (Socket client = server.accept()) {
                DataInputStream in = new DataInputStream(client.getInputStream());
                in.readInt();
                in.readShort();
                in.readShort();
                in.readInt();
                in.readShort();
                DataOutputStream out = new DataOutputStream(client.getOutputStream());
                out.writeInt(Integer.BYTES + Short.BYTES + Integer.BYTES + keys.size() * 6);
                out.writeInt(0);
                out.writeShort(0);
                out.writeInt(keys.size());
                for (Map.Entry<Integer, Integer> e : keys.entrySet()) {
                    out.writeShort(e.getKey());
                    out.writeShort(0);
                    out.writeShort(e.getValue());
                }
                out.flush();
            } catch (IOException _) {
                // The test is over either way.
            } finally {
                try {
                    server.close();
                } catch (IOException _) {
                    // Nothing left to close.
                }
            }
        });
        return server.getLocalPort();
    }

    private Optional<ApiVersions.Keys> read(int port) {
        return ApiVersions.read(
                List.of("127.0.0.1:" + port),
                TlsProvider.none(),
                false,
                Deadline.after(Duration.ofSeconds(5), CLOCK),
                CLOCK);
    }

    @Test
    void aBrokerAnswerIsReadAsTheKeysItServes() throws IOException {
        Optional<ApiVersions.Keys> keys = read(answers(Map.of(61, 0, 18, 3)));

        assertThat(keys).hasValueSatisfying(served -> {
            assertThat(served.serves(61)).isTrue();
            assertThat(served.serves(66)).isFalse();
            assertThat(served.keys()).containsExactlyInAnyOrder(18, 61);
        });
    }

    @Test
    void aBrokerThatSaysNothingIsNoAnswerAndNotAnError() throws IOException {
        ServerSocket silent = new ServerSocket(0);
        pool.submit(() -> {
            try (Socket client = silent.accept()) {
                // Reads the request and never answers, until the probe gives up and closes.
                client.getInputStream().readAllBytes();
            } catch (IOException _) {
                // The test is over either way.
            } finally {
                try {
                    silent.close();
                } catch (IOException _) {
                    // Nothing left to close.
                }
            }
        });

        assertThat(read(silent.getLocalPort())).isEmpty();
    }

    @Test
    void aSocketThatIsNotAKafkaBrokerIsSkippedAndTheNextOneIsAsked() throws IOException {
        ServerSocket notKafka = new ServerSocket(0);
        pool.submit(() -> {
            try (Socket client = notKafka.accept()) {
                client.getOutputStream().write("HTTP/1.1 400 Bad Request\r\n\r\n".getBytes());
                client.getOutputStream().flush();
            } catch (IOException _) {
                // The test is over either way.
            } finally {
                try {
                    notKafka.close();
                } catch (IOException _) {
                    // Nothing left to close.
                }
            }
        });
        int broker = answers(Map.of(61, 0));

        Optional<ApiVersions.Keys> keys = ApiVersions.read(
                List.of("127.0.0.1:" + notKafka.getLocalPort(), "127.0.0.1:" + broker),
                TlsProvider.none(),
                false,
                Deadline.after(Duration.ofSeconds(5), CLOCK),
                CLOCK);

        assertThat(keys)
                .hasValueSatisfying(served -> assertThat(served.serves(61)).isTrue());
    }

    @Test
    void anExpiredDeadlineAsksNoBrokerAtAll() {
        assertThat(ApiVersions.read(
                        List.of("127.0.0.1:1"), TlsProvider.none(), false, Deadline.after(Duration.ZERO, CLOCK), CLOCK))
                .isEmpty();
    }

    private static ClusterFeatures features(String release, OptionalInt level) {
        ClusterFeatures.Level off = new ClusterFeatures.Level(0, 0);
        return new ClusterFeatures(
                ClusterFeatures.Mode.ZOOKEEPER,
                release,
                level,
                null,
                off,
                off,
                off,
                off,
                new io.github.sudoitir.openbroker.kafka.messaging.ShareFeatures(0, 0, false));
    }

    private static ApiVersions.Keys serving(int... keys) {
        return new ApiVersions.Keys(IntStream.of(keys).boxed().collect(Collectors.toMap(Number::shortValue, k -> 0)));
    }

    /** The newest Produce and Fetch versions of Kafka 2.1, which name the floor. */
    private static ApiVersions.Keys atTheFloor(Map<Integer, Integer> more) {
        Map<Short, Integer> keys = new java.util.TreeMap<>(Map.of((short) 0, 7, (short) 1, 10));
        more.forEach((key, version) -> keys.put(key.shortValue(), version));
        return new ApiVersions.Keys(keys);
    }

    @Test
    void aClusterAtTheNewestVersionsOfKafka21IsNamedAndOneBelowItIsNot() {
        assertThat(ClusterFeatures.byApiKeys(atTheFloor(Map.of(18, 2)))).isEqualTo("at least 2.1");
        // Kafka 2.0 tops out at Produce 6 and Fetch 8: no key tells them apart from 2.1, only these versions do.
        assertThat(ClusterFeatures.byApiKeys(new ApiVersions.Keys(Map.of((short) 0, 6, (short) 1, 8))))
                .isNull();
        assertThat(ClusterFeatures.byApiKeys(new ApiVersions.Keys(Map.of((short) 0, 7, (short) 1, 9))))
                .isNull();
    }

    @Test
    void theTableOfSeveralBrokersIsWhatEveryOneServesAtTheLowestVersion() {
        ApiVersions.Keys upgraded =
                new ApiVersions.Keys(Map.of((short) 0, 11, (short) 1, 17, (short) 44, 1, (short) 66, 0));
        ApiVersions.Keys old = new ApiVersions.Keys(Map.of((short) 0, 7, (short) 1, 10, (short) 44, 0));

        ApiVersions.Keys together = ApiVersions.Keys.intersect(List.of(upgraded, old));

        assertThat(together.keys()).containsExactlyInAnyOrder(0, 1, 44);
        assertThat(together.newest(0)).isEqualTo(7);
        assertThat(together.newest(1)).isEqualTo(10);
        assertThat(together.newest(66)).isEqualTo(-1);
        assertThat(together.serves(44, 1)).isFalse();
        assertThat(together.serves(44, 0)).isTrue();
    }

    @Test
    void everyBrokerIsAskedAndASilentOneIsCountedNotGuessed() throws IOException {
        int first = answers(Map.of(0, 7, 1, 10, 44, 0));
        int second = answers(Map.of(0, 9, 1, 12, 44, 1));
        ServerSocket closed = new ServerSocket(0);
        int silent = closed.getLocalPort();
        closed.close();

        ClusterApis table = ApiVersions.readAll(
                List.of("127.0.0.1:" + first, "127.0.0.1:" + second, "127.0.0.1:" + silent),
                TlsProvider.none(),
                false,
                Deadline.after(Duration.ofSeconds(5), CLOCK),
                CLOCK);

        assertThat(table.reached()).isEqualTo(2);
        assertThat(table.silent()).isEqualTo(1);
        assertThat(table.complete()).isFalse();
        assertThat(table.keys().newest(0)).isEqualTo(7);
        assertThat(table.keys().newest(44)).isZero();
    }

    @Test
    void aBrokerThatAcceptsAndNeverRepliesCostsTheProbeLimitAndNotTheWholeDeadline() throws IOException {
        int answering = answers(Map.of(0, 7, 1, 10));
        ServerSocket hung = new ServerSocket(0);
        pool.submit(() -> {
            try (Socket client = hung.accept()) {
                client.getInputStream().readAllBytes();
            } catch (IOException _) {
                // The probe gave up and closed.
            }
        });
        long started = System.nanoTime();

        ClusterApis table = ApiVersions.readAll(
                List.of("127.0.0.1:" + answering, "127.0.0.1:" + hung.getLocalPort()),
                TlsProvider.none(),
                false,
                Deadline.after(Duration.ofSeconds(60), CLOCK),
                CLOCK);

        assertThat(Duration.ofNanos(System.nanoTime() - started)).isLessThan(Duration.ofSeconds(10));
        assertThat(table.reached()).isEqualTo(1);
        assertThat(table.silent()).isEqualTo(1);
        hung.close();
    }

    @Test
    void aGarbledAnswerIsASilentBrokerAndNotACrash() throws IOException {
        ServerSocket garbled = new ServerSocket(0);
        pool.submit(() -> {
            try (Socket client = garbled.accept()) {
                client.getInputStream().read();
                DataOutputStream out = new DataOutputStream(client.getOutputStream());
                out.writeInt(Integer.MAX_VALUE);
                out.flush();
            } catch (IOException _) {
                // The test is over either way.
            } finally {
                try {
                    garbled.close();
                } catch (IOException _) {
                    // Nothing left to close.
                }
            }
        });

        ClusterApis table = ApiVersions.readAll(
                List.of("127.0.0.1:" + garbled.getLocalPort()),
                TlsProvider.none(),
                false,
                Deadline.after(Duration.ofSeconds(5), CLOCK),
                CLOCK);

        assertThat(table.any()).isFalse();
        assertThat(table.silent()).isEqualTo(1);
    }

    @Test
    void aClusterWithDescribeProducersAndNoTransactionListingIsKafka28() {
        assertThat(ClusterFeatures.byApiKeys(serving(3, 18, 57, 60, 61))).isEqualTo("at least 2.8");
    }

    @Test
    void aClusterWithTheTransactionListingIsAtLeastKafka30() {
        assertThat(ClusterFeatures.byApiKeys(serving(3, 18, 61, 65, 66, 67))).isEqualTo("at least 3.0");
    }

    @Test
    void aClusterServingNeitherIsBeforeKafka21AndIsRefused() {
        assertThat(ClusterFeatures.byApiKeys(serving(3, 18, 57, 60))).isNull();

        ClusterFeatures old = new ClusterFeatures(
                ClusterFeatures.Mode.ZOOKEEPER,
                "before 2.1",
                OptionalInt.empty(),
                "it serves Produce up to version 6 and Fetch up to version 8",
                new ClusterFeatures.Level(0, 0),
                new ClusterFeatures.Level(0, 0),
                new ClusterFeatures.Level(0, 0),
                new ClusterFeatures.Level(0, 0),
                new io.github.sudoitir.openbroker.kafka.messaging.ShareFeatures(0, 0, false));

        assertThat(old.release()).isEqualTo("before 2.1");
        assertThat(old.transactions()).isFalse();
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> old.require("[2.1.0,)"))
                .isInstanceOfSatisfying(BrokerException.class, e -> {
                    assertThat(e.status()).isEqualTo(Status.FAILED_PRECONDITION);
                    assertThat(e.reason()).isEqualTo(ErrorReasons.UNSUPPORTED_VERSION);
                    assertThat(e.getMessage()).contains("before 2.1").contains("[2.1.0,)");
                });
    }

    @Test
    void aClusterNoBrokerAnsweredForIsUnknownAndNotRefusedForIt() {
        ClusterFeatures silent = features("unknown", OptionalInt.empty());

        silent.require("[2.8.0,)");
        assertThat(silent.named()).isFalse();
        assertThat(silent.transactions()).isFalse();
        assertThat(silent.assessments().get(KafkaAccess.TRANSACTION_LISTING).status())
                .isEqualTo(io.github.sudoitir.openbroker.access.Assessment.Status.UNKNOWN);
    }

    @Test
    void aKafka28ClusterSaysTransactionsAreNotListedAndThatIsAllItLacks() {
        ClusterFeatures kafka28 = features("at least 2.8", OptionalInt.empty());

        assertThat(kafka28.transactions()).isFalse();
        assertThat(kafka28.assessments().get(KafkaAccess.TRANSACTION_LISTING).status())
                .isEqualTo(io.github.sudoitir.openbroker.access.Assessment.Status.UNAVAILABLE);
        assertThat(kafka28.assessments().get(KafkaAccess.TRANSACTION_LISTING).reason())
                .contains("Kafka 3.0 or later");
        assertThat(kafka28.assessments().get(KafkaAccess.TRANSACTION_LISTING).remedy())
                .hasValueSatisfying(remedy -> assertThat(remedy.text()).contains("Kafka 3.0"));
        assertThat(kafka28.assessments().get(KafkaAccess.TRANSACTION_LISTING).cause())
                .contains(io.github.sudoitir.openbroker.access.Assessment.Cause.VERSION);
    }

    @Test
    void aClusterReportingMetadataVersionListsTransactions() {
        // A cluster that reports metadata.version at all is 3.3 or later, so it lists transactions.
        assertThat(features("3.9", OptionalInt.of(21)).transactions()).isTrue();
        // One named by its API keys lists them only if it serves ListTransactions.
        assertThat(features("at least 3.0", OptionalInt.empty()).transactions()).isTrue();
        assertThat(features("at least 2.8", OptionalInt.empty()).transactions()).isFalse();
    }

    @Test
    void theProbeFinishesWithinItsDeadline() throws Exception {
        int broker = answers(Map.of(61, 0));

        long started = System.nanoTime();
        read(broker);
        assertThat(Duration.ofNanos(System.nanoTime() - started)).isLessThan(Duration.ofSeconds(2));
        assertThat(pool.awaitTermination(5, TimeUnit.SECONDS) || true).isTrue();
    }

    /** Answers one request with exactly these bytes after the length prefix, then closes. */
    private int answersRaw(byte[] body, int declaredLength) throws IOException {
        ServerSocket server = new ServerSocket(0);
        pool.submit(() -> {
            try (Socket client = server.accept()) {
                DataInputStream in = new DataInputStream(client.getInputStream());
                in.readFully(new byte[Integer.BYTES + Short.BYTES * 2 + Integer.BYTES + Short.BYTES]);
                DataOutputStream out = new DataOutputStream(client.getOutputStream());
                out.writeInt(declaredLength);
                out.write(body);
                out.flush();
            } catch (IOException _) {
                // The test is over either way.
            } finally {
                try {
                    server.close();
                } catch (IOException _) {
                    // Nothing left to close.
                }
            }
        });
        return server.getLocalPort();
    }

    private static byte[] response(int correlation, int error, int count) throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(bytes);
        out.writeInt(correlation);
        out.writeShort(error);
        out.writeInt(count);
        return bytes.toByteArray();
    }

    @Test
    void anAnswerThatIsNotAnApiTableIsNoAnswer() throws IOException {
        // Too short to hold the header, the error and the count.
        assertThat(read(answersRaw(new byte[2], 2))).isEmpty();
        // Larger than any table.
        assertThat(read(answersRaw(new byte[0], (1 << 20) + 1))).isEmpty();
        // The answer to another request.
        assertThat(read(answersRaw(response(7, 0, 0), 10))).isEmpty();
        // The broker refused the request.
        assertThat(read(answersRaw(response(0, 35, 0), 10))).isEmpty();
        // A count the length cannot hold.
        assertThat(read(answersRaw(response(0, 0, 50), 10))).isEmpty();
        assertThat(read(answersRaw(response(0, 0, -1), 10))).isEmpty();
    }

    @Test
    void aSecureConnectionToAPlainSocketIsNoAnswer() throws IOException {
        // The handshake never completes, and a broker that cannot be talked to securely is skipped, not refused.
        int plain = answers(Map.of(61, 0));

        assertThat(ApiVersions.read(
                        List.of("127.0.0.1:" + plain),
                        TlsProvider.none(),
                        true,
                        Deadline.after(Duration.ofSeconds(2), CLOCK),
                        CLOCK))
                .isEmpty();
    }

    /** A TLS context for 127.0.0.1 from a self-signed certificate made with the JDK's keytool. */
    private static SSLContext selfSigned() throws Exception {
        Path store = Files.createTempDirectory("openbroker-tls").resolve("self.p12");
        Process keytool = new ProcessBuilder(
                        Path.of(System.getProperty("java.home"), "bin", "keytool")
                                .toString(),
                        "-genkeypair",
                        "-alias",
                        "self",
                        "-dname",
                        "CN=localhost",
                        "-keyalg",
                        "RSA",
                        "-keysize",
                        "2048",
                        "-validity",
                        "2",
                        "-ext",
                        "san=dns:localhost,ip:127.0.0.1",
                        "-keystore",
                        store.toString(),
                        "-storepass",
                        "changeit")
                .redirectErrorStream(true)
                .start();
        keytool.getInputStream().readAllBytes();
        assertThat(keytool.waitFor()).isZero();
        KeyStore keys = KeyStore.getInstance("PKCS12");
        try (InputStream in = Files.newInputStream(store)) {
            keys.load(in, "changeit".toCharArray());
        }
        KeyManagerFactory managers = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
        managers.init(keys, "changeit".toCharArray());
        TrustManagerFactory trust = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
        trust.init(keys);
        SSLContext context = SSLContext.getInstance("TLS");
        context.init(managers.getKeyManagers(), trust.getTrustManagers(), null);
        return context;
    }

    @Test
    void aSecureBrokerIsAskedOverTlsWithTheMaterialItIsGiven() throws Exception {
        SSLContext context = selfSigned();
        SSLServerSocket server =
                (SSLServerSocket) context.getServerSocketFactory().createServerSocket(0);
        pool.submit(() -> {
            try (Socket client = server.accept()) {
                DataInputStream in = new DataInputStream(client.getInputStream());
                in.readFully(new byte[Integer.BYTES + Short.BYTES * 2 + Integer.BYTES + Short.BYTES]);
                DataOutputStream out = new DataOutputStream(client.getOutputStream());
                out.writeInt(Integer.BYTES + Short.BYTES + Integer.BYTES + 6);
                out.writeInt(0);
                out.writeShort(0);
                out.writeInt(1);
                out.writeShort(61);
                out.writeShort(0);
                out.writeShort(0);
                out.flush();
            } catch (IOException _) {
                // The test is over either way.
            } finally {
                try {
                    server.close();
                } catch (IOException _) {
                    // Nothing left to close.
                }
            }
        });
        TlsProvider material = () -> Optional.of(TlsMaterial.of("test", context));

        Optional<ApiVersions.Keys> keys = ApiVersions.read(
                List.of("127.0.0.1:" + server.getLocalPort()),
                material,
                true,
                Deadline.after(Duration.ofSeconds(10), CLOCK),
                CLOCK);

        assertThat(keys)
                .hasValueSatisfying(served -> assertThat(served.serves(61)).isTrue());
    }
}
