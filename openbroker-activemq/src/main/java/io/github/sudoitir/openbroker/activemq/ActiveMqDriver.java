package io.github.sudoitir.openbroker.activemq;

import io.github.sudoitir.openbroker.BrokerException;
import io.github.sudoitir.openbroker.BrokerSystem;
import io.github.sudoitir.openbroker.ClusterConnection;
import io.github.sudoitir.openbroker.ClusterSpec;
import io.github.sudoitir.openbroker.ConnectionReport;
import io.github.sudoitir.openbroker.ConnectionSchema;
import io.github.sudoitir.openbroker.CredentialSource;
import io.github.sudoitir.openbroker.Endpoint;
import io.github.sudoitir.openbroker.NodeSpec;
import io.github.sudoitir.openbroker.Plane;
import io.github.sudoitir.openbroker.activemq.internal.ClusterContext;
import io.github.sudoitir.openbroker.activemq.internal.Refusals;
import io.github.sudoitir.openbroker.activemq.internal.StoreGroups;
import io.github.sudoitir.openbroker.activemq.internal.admin.ActiveMqConnection;
import io.github.sudoitir.openbroker.activemq.internal.messaging.ActiveMqMessaging;
import io.github.sudoitir.openbroker.spi.BrokerDriver;
import io.github.sudoitir.openbroker.spi.DriverContext;
import java.util.List;
import java.util.Set;
import java.util.regex.Pattern;

/**
 * The Apache ActiveMQ Classic driver, for ActiveMQ Classic 5.18 and later. The declared nodes are the brokers of a
 * network, each with its own store, unless {@link ActiveMqOptions#STORE_GROUPS} says which of them share one store: of
 * the nodes of a store group one serves and the others wait for its lock. Each node has a {@code DATA} endpoint with protocol {@code
 * openwire} ({@code tcp://host:61616} or {@code ssl://host:61617}), and may have a {@code MANAGEMENT} endpoint with
 * protocol {@code jolokia} (the console's Jolokia agent, such as {@code http://host:8161/api/jolokia}). Without
 * management, messages still move.
 */
public final class ActiveMqDriver implements BrokerDriver {

    /** The system id, and the prefix of every kind this driver defines. */
    public static final String SYSTEM = "activemq";

    /** An OpenWire address the driver dials: {@code tcp} or {@code ssl}, a host and a port, nothing more. */
    private static final Pattern OPENWIRE_ADDRESS = Pattern.compile("(tcp|ssl)://[^/?#,()\\s]+:\\d{1,5}");

    private static final BrokerSystem DESCRIPTION = new BrokerSystem(
            SYSTEM,
            "Apache ActiveMQ Classic",
            "[5.18.0,)",
            1,
            Set.of("org.apache.activemq.", "org.fusesource.hawtbuf."),
            List.of(ActiveMqFilters.DIALECT));

    @Override
    public BrokerSystem system() {
        return DESCRIPTION;
    }

    @Override
    public ConnectionSchema schema() {
        return ActiveMqOptions.SCHEMA;
    }

    @Override
    public ConnectionReport verify(ClusterSpec cluster, CredentialSource credentials, DriverContext context) {
        try (ActiveMqConnection connection = open(cluster, credentials, context)) {
            return connection.verify();
        }
    }

    @Override
    public ClusterConnection connect(ClusterSpec cluster, CredentialSource credentials, DriverContext context) {
        return open(cluster, credentials, context);
    }

    private static ActiveMqConnection open(ClusterSpec spec, CredentialSource credentials, DriverContext context) {
        requireShape(spec);
        ClusterContext cluster = new ClusterContext(spec, credentials, context);
        return new ActiveMqConnection(DESCRIPTION, cluster, admin -> new ActiveMqMessaging(cluster, admin));
    }

    /**
     * Checks the nodes and options of {@code cluster}: at least one node, no cluster-wide endpoint, every node with an
     * {@code openwire} endpoint at {@code tcp://host:port} or {@code ssl://host:port}, every management endpoint a
     * {@code jolokia} endpoint over {@code http} or {@code https}, valid options, and store groups that name declared
     * nodes, each in one group only.
     *
     * @throws BrokerException {@code INVALID_ARGUMENT}, request not sent
     */
    static void requireShape(ClusterSpec cluster) {
        if (!cluster.clusterEndpoints().isEmpty()) {
            throw Refusals.invalid(
                    "Declare each node with its own endpoints;" + " ActiveMQ Classic has no cluster-wide endpoint.");
        }
        if (cluster.nodes().isEmpty()) {
            throw Refusals.invalid("Declare at least one node, with an openwire endpoint.");
        }
        for (NodeSpec node : cluster.nodes()) {
            if (node.endpoint(Plane.DATA, ActiveMqOptions.OPENWIRE).isEmpty()) {
                throw Refusals.invalid("Node " + node.id() + " needs an openwire endpoint (tcp://host:port or"
                        + " ssl://host:port): messages move over it.");
            }
            for (Endpoint endpoint : node.endpoints()) {
                requireEndpoint(node, endpoint);
            }
        }
        ActiveMqOptions.watchInterval(cluster);
        StoreGroups.of(cluster);
    }

    private static void requireEndpoint(NodeSpec node, Endpoint endpoint) {
        if (endpoint.plane() == Plane.DATA && endpoint.protocol().equals(ActiveMqOptions.OPENWIRE)) {
            if (!OPENWIRE_ADDRESS.matcher(endpoint.address()).matches()) {
                throw Refusals.invalid("Node " + node.id() + " has an openwire address that is not tcp://host:port or"
                        + " ssl://host:port. Failover, discovery and other transports, and transport options, are"
                        + " not accepted.");
            }
        } else if (endpoint.plane() == Plane.MANAGEMENT && endpoint.protocol().equals(ActiveMqOptions.JOLOKIA)) {
            String address = endpoint.address();
            if (!address.startsWith("http://") && !address.startsWith("https://")) {
                throw Refusals.invalid("Node " + node.id() + " has a jolokia endpoint that is not http or https.");
            }
        } else {
            throw Refusals.invalid("Node " + node.id() + " has a " + endpoint.plane() + " endpoint with protocol '"
                    + endpoint.protocol() + "'; ActiveMQ Classic takes openwire data endpoints and jolokia management"
                    + " endpoints.");
        }
    }
}
