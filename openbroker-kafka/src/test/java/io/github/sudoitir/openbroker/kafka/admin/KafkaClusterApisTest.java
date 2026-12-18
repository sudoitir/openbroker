package io.github.sudoitir.openbroker.kafka.admin;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.sudoitir.openbroker.ClusterSpec;
import io.github.sudoitir.openbroker.ConnectOptions;
import io.github.sudoitir.openbroker.CredentialSource;
import io.github.sudoitir.openbroker.Deadline;
import io.github.sudoitir.openbroker.Endpoint;
import io.github.sudoitir.openbroker.Plane;
import io.github.sudoitir.openbroker.kafka.KafkaOptions;
import io.github.sudoitir.openbroker.spi.DriverContext;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.ServerSocket;
import java.net.Socket;
import java.time.Clock;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/** A connection asks each broker once, asks again when it re-reads the cluster, and sees an upgrade only then. */
class KafkaClusterApisTest {

    private final ExecutorService pool = Executors.newCachedThreadPool();
    private final AtomicReference<Map<Integer, Integer>> served = new AtomicReference<>();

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
        ClusterSpec spec = new ClusterSpec(
                List.of(), List.of(Endpoint.of(Plane.DATA, KafkaOptions.PROTOCOL, "127.0.0.1:" + port)), Map.of());
        DriverContext context = new DriverContext() {
            @Override
            public ConnectOptions options() {
                return ConnectOptions.defaults();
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
    void aBrokerIsAskedOnceAndAReconfigureAsksItAgain() throws IOException {
        served.set(Map.of(0, 6, 1, 8));
        try (ServerSocket server = broker()) {
            KafkaCluster cluster = cluster(server.getLocalPort());

            assertThat(read(cluster))
                    .hasValueSatisfying(
                            keys -> assertThat(ApiRequirements.atFloor(keys)).isFalse());
            // The broker is upgraded in place: this connection keeps what it was told, a new description asks again.
            served.set(Map.of(0, 7, 1, 10));
            assertThat(read(cluster))
                    .hasValueSatisfying(
                            keys -> assertThat(ApiRequirements.atFloor(keys)).isFalse());

            cluster.reconfigure(new ClusterSpec(
                    List.of(),
                    List.of(Endpoint.of(Plane.DATA, KafkaOptions.PROTOCOL, "127.0.0.1:" + server.getLocalPort())),
                    Map.of()));
            assertThat(read(cluster))
                    .hasValueSatisfying(
                            keys -> assertThat(ApiRequirements.atFloor(keys)).isTrue());
        }
    }
}
