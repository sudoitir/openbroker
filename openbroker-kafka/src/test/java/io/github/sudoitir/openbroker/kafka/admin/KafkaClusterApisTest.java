package io.github.sudoitir.openbroker.kafka.admin;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.sudoitir.openbroker.ClusterSpec;
import io.github.sudoitir.openbroker.ConnectOptions;
import io.github.sudoitir.openbroker.CredentialSource;
import io.github.sudoitir.openbroker.Deadline;
import io.github.sudoitir.openbroker.Endpoint;
import io.github.sudoitir.openbroker.NodeId;
import io.github.sudoitir.openbroker.Plane;
import io.github.sudoitir.openbroker.access.Assessment;
import io.github.sudoitir.openbroker.kafka.KafkaOptions;
import io.github.sudoitir.openbroker.spi.DriverContext;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.ServerSocket;
import java.net.Socket;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.DescribeClusterResult;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.internals.KafkaFutureImpl;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentMatchers;
import org.mockito.Mockito;

/** A connection asks each broker once, asks again when it re-reads the cluster, and sees an upgrade only then. */
class KafkaClusterApisTest {

    private final ExecutorService pool = Executors.newCachedThreadPool();
    private final AtomicReference<Map<Integer, Integer>> served = new AtomicReference<>();
    private final java.util.concurrent.atomic.AtomicInteger silent = new java.util.concurrent.atomic.AtomicInteger(-1);

    @AfterEach
    void stop() {
        pool.shutdownNow();
    }

    /** A broker that answers every ApiVersions request with whatever {@code served} holds at that moment. */
    private ServerSocket broker() throws IOException {
        ServerSocket server = new ServerSocket(0);
        pool.submit(() -> {
            while (!server.isClosed()) {
                try (Socket client = server.accept()) {
                    if (silent.get() == server.getLocalPort()) {
                        // A broker that hangs up on the probe.
                        continue;
                    }
                    DataInputStream in = new DataInputStream(client.getInputStream());
                    in.readInt();
                    in.readShort();
                    in.readShort();
                    in.readInt();
                    in.readShort();
                    Map<Integer, Integer> keys = served.get();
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
                    // One request per connection; the next accept follows.
                }
            }
        });
        return server;
    }

    private static KafkaCluster cluster(int port) {
        return cluster(port, Clock.systemUTC());
    }

    private static KafkaCluster cluster(int port, Clock clock) {
        ClusterSpec spec = new ClusterSpec(
                List.of(), List.of(Endpoint.of(Plane.DATA, KafkaOptions.PROTOCOL, "127.0.0.1:" + port)), Map.of());
        DriverContext context = new DriverContext() {
            @Override
            public ConnectOptions options() {
                return ConnectOptions.defaults().withClock(clock);
            }

            @Override
            public <T extends AutoCloseable> T shared(String key, Class<T> type, Supplier<T> factory) {
                return factory.get();
            }

            @Override
            public void evict(String key) {
                // No shared client is kept.
            }
        };
        return new KafkaCluster(spec, CredentialSource.none(), context);
    }

    private static Optional<ApiVersions.Keys> read(KafkaCluster cluster) {
        return cluster.apiKeys(Deadline.after(Duration.ofSeconds(5), Clock.systemUTC()))
                .get();
    }

    @Test
    void aBrokerIsAskedOnceAndAReconfigureOrAReReadAsksItAgain() throws IOException {
        served.set(Map.of(0, 6, 1, 8));
        try (ServerSocket server = broker()) {
            KafkaCluster cluster = cluster(server.getLocalPort());

            assertThat(read(cluster))
                    .hasValueSatisfying(
                            keys -> assertThat(ApiRequirements.atFloor(keys)).isFalse());
            // The broker is upgraded in place: this connection keeps what it was told until it is re-read.
            served.set(Map.of(0, 7, 1, 10));
            assertThat(read(cluster))
                    .hasValueSatisfying(
                            keys -> assertThat(ApiRequirements.atFloor(keys)).isFalse());

            cluster.forgetBrokers();
            assertThat(read(cluster))
                    .hasValueSatisfying(
                            keys -> assertThat(ApiRequirements.atFloor(keys)).isTrue());

            served.set(Map.of(0, 6, 1, 8));
            cluster.reconfigure(new ClusterSpec(
                    List.of(),
                    List.of(Endpoint.of(Plane.DATA, KafkaOptions.PROTOCOL, "127.0.0.1:" + server.getLocalPort())),
                    Map.of()));
            assertThat(read(cluster))
                    .hasValueSatisfying(
                            keys -> assertThat(ApiRequirements.atFloor(keys)).isFalse());
        }
    }

    @Test
    void aReReadDropsWhatWasDecidedFromTheBrokersAndAStaleTableDecidesNothing() throws IOException {
        served.set(Map.of(0, 7, 1, 10));
        try (ServerSocket server = broker()) {
            KafkaCluster cluster = cluster(server.getLocalPort());
            ClusterApis old = new ClusterApis(new ApiVersions.Keys(Map.of((short) 0, 7)), 1, 0, false);
            cluster.useApis(old);
            ApiRequirements.Requirement write = ApiRequirements.ALL.stream()
                    .filter(r -> r.capability().equals(KafkaAccess.BROKER_CONFIG_WRITE))
                    .findFirst()
                    .orElseThrow();

            assertThat(cluster.decidedBy(write, old).status()).isEqualTo(Assessment.Status.UNAVAILABLE);
            assertThat(cluster.decided(KafkaAccess.BROKER_CONFIG_WRITE)).isPresent();
            cluster.decide(KafkaAccess.TIERED_OFFSETS, Assessment.unavailable("old", Optional.empty()));

            cluster.forgetBrokers();

            assertThat(cluster.decided(KafkaAccess.BROKER_CONFIG_WRITE)).isEmpty();
            assertThat(cluster.decided(KafkaAccess.TIERED_OFFSETS)).isEmpty();
            // A thread that read the old table before the re-read cannot make its lack stick after it.
            assertThat(cluster.decidedBy(write, old).status()).isEqualTo(Assessment.Status.UNAVAILABLE);
            assertThat(cluster.decided(KafkaAccess.BROKER_CONFIG_WRITE)).isEmpty();
        }
    }

    @Test
    void aTableWithASilentBrokerIsReadAgainAfterThirtySeconds() throws IOException {
        served.set(Map.of(0, 7, 1, 10, 44, 0));
        MutableClock clock = new MutableClock();
        try (ServerSocket first = broker();
                ServerSocket second = broker()) {
            KafkaCluster cluster = cluster(first.getLocalPort(), clock);
            Admin admin = advertising(first.getLocalPort(), second.getLocalPort());
            Await await = new Await(Deadline.after(Duration.ofSeconds(5), clock), clock, NodeId.of("cluster"));
            Deadline deadline = Deadline.after(Duration.ofSeconds(5), clock);
            // Both brokers are advertised; the second one hangs up on the probe.
            silent.set(second.getLocalPort());

            ClusterApis first1 = cluster.apis(admin, await, deadline);
            assertThat(first1.complete()).isFalse();
            assertThat(first1.silent()).isEqualTo(1);

            silent.set(-1);
            clock.advance(Duration.ofSeconds(10));
            assertThat(cluster.apis(admin, await, Deadline.after(Duration.ofSeconds(5), clock)))
                    .isSameAs(first1);

            clock.advance(Duration.ofSeconds(25));
            // A caller's deadline is made for its own call: the one above ran out with the clock.
            Deadline later = Deadline.after(Duration.ofSeconds(5), clock);
            assertThat(cluster.apis(admin, await, later).complete()).isTrue();
        }
    }

    private static Admin advertising(int... ports) {
        Admin admin = Mockito.mock(Admin.class);
        DescribeClusterResult result = Mockito.mock(DescribeClusterResult.class);
        KafkaFutureImpl<Collection<Node>> nodes = new KafkaFutureImpl<>();
        List<Node> list = new java.util.ArrayList<>();
        for (int i = 0; i < ports.length; i++) {
            list.add(new Node(i + 1, "127.0.0.1", ports[i]));
        }
        nodes.complete(list);
        Mockito.when(result.nodes()).thenReturn(nodes);
        Mockito.when(admin.describeCluster(ArgumentMatchers.any())).thenReturn(result);
        return admin;
    }

    /** A clock the test moves. */
    private static final class MutableClock extends Clock {
        private volatile Instant now = Instant.parse("2026-12-18T12:00:00Z");

        void advance(Duration by) {
            now = now.plus(by);
        }

        @Override
        public ZoneId getZone() {
            return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(ZoneId zone) {
            return this;
        }

        @Override
        public Instant instant() {
            return now;
        }
    }
}
