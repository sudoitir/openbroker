package io.github.sudoitir.openbroker.activemq.internal.admin;

import io.github.sudoitir.openbroker.ClusterSpec;
import io.github.sudoitir.openbroker.ConnectOptions;
import io.github.sudoitir.openbroker.CredentialSource;
import io.github.sudoitir.openbroker.Credentials;
import io.github.sudoitir.openbroker.Endpoint;
import io.github.sudoitir.openbroker.NodeId;
import io.github.sudoitir.openbroker.NodeSpec;
import io.github.sudoitir.openbroker.Plane;
import io.github.sudoitir.openbroker.activemq.ActiveMqOptions;
import io.github.sudoitir.openbroker.activemq.internal.ClusterContext;
import io.github.sudoitir.openbroker.activemq.internal.jolokia.FixtureServer;
import io.github.sudoitir.openbroker.spi.DriverContext;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Supplier;

/** One fake broker behind one HTTP server per declared node, and the cluster built over them. */
final class Harness implements AutoCloseable {

    final List<FixtureServer> servers = new ArrayList<>();
    final List<FakeBroker> brokers = new ArrayList<>();
    final ClusterContext context;
    final Cluster cluster;

    /** One node per flag; a true flag is a standby. */
    static Harness of(boolean... standby) {
        return new Harness(Map.of(), standby);
    }

    /** One node per flag, all sharing one store: a pair, as a shared-store broker declares it. */
    static Harness pair(boolean... standby) {
        List<String> ids = new ArrayList<>();
        for (int i = 0; i < standby.length; i++) {
            ids.add("node-" + (i + 1));
        }
        return new Harness(Map.of(ActiveMqOptions.STORE_GROUPS, String.join(",", ids)), standby);
    }

    static Harness of(Map<String, String> options, boolean... standby) {
        return new Harness(options, standby);
    }

    private Harness(Map<String, String> options, boolean... standby) {
        List<NodeSpec> nodes = new ArrayList<>();
        for (int i = 0; i < standby.length; i++) {
            FakeBroker broker = new FakeBroker(standby[i]);
            FixtureServer server = new FixtureServer().route(broker::handle);
            brokers.add(broker);
            servers.add(server);
            nodes.add(node("node-" + (i + 1), server.endpoint().toString(), 61616 + i));
        }
        this.context = new ClusterContext(
                ClusterSpec.ofNodes(nodes).withOptions(options),
                CredentialSource.of(Credentials.usernamePassword("admin", "admin")),
                new Context(ConnectOptions.defaults()));
        this.cluster = new Cluster(context);
    }

    /** A harness over nodes the caller specifies, with no server of its own. */
    Harness(List<NodeSpec> nodes) {
        this.context = new ClusterContext(
                ClusterSpec.ofNodes(nodes),
                CredentialSource.of(Credentials.usernamePassword("admin", "admin")),
                new Context(ConnectOptions.defaults()));
        this.cluster = new Cluster(context);
    }

    static NodeSpec node(String id, String jolokia, int openwirePort) {
        List<Endpoint> endpoints = new ArrayList<>();
        endpoints.add(Endpoint.of(Plane.DATA, ActiveMqOptions.OPENWIRE, "tcp://127.0.0.1:" + openwirePort));
        if (jolokia != null) {
            endpoints.add(Endpoint.of(Plane.MANAGEMENT, ActiveMqOptions.JOLOKIA, jolokia));
        }
        return new NodeSpec(NodeId.of(id), endpoints);
    }

    @Override
    public void close() {
        servers.forEach(FixtureServer::close);
    }

    private static final class Context implements DriverContext {

        private final Map<String, AutoCloseable> shared = new ConcurrentHashMap<>();
        private final ConnectOptions options;

        Context(ConnectOptions options) {
            this.options = options;
        }

        @Override
        public ConnectOptions options() {
            return options;
        }

        @Override
        public <T extends AutoCloseable> T shared(String key, Class<T> type, Supplier<T> factory) {
            return type.cast(shared.computeIfAbsent(key, k -> factory.get()));
        }

        @Override
        public void evict(String key) {
            AutoCloseable old = shared.remove(key);
            if (old != null) {
                try {
                    old.close();
                } catch (Exception e) {
                    throw new IllegalStateException(e);
                }
            }
        }
    }
}
