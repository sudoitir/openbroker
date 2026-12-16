package io.github.sudoitir.openbroker.activemq.internal.openwire;

import io.github.sudoitir.openbroker.BrokerException;
import io.github.sudoitir.openbroker.ConnectOptions;
import io.github.sudoitir.openbroker.CredentialSource;
import io.github.sudoitir.openbroker.Credentials;
import io.github.sudoitir.openbroker.Plane;
import io.github.sudoitir.openbroker.TlsMaterial;
import io.github.sudoitir.openbroker.activemq.internal.ClusterContext;
import io.github.sudoitir.openbroker.activemq.internal.NodeHandle;
import io.github.sudoitir.openbroker.activemq.internal.Refusals;
import jakarta.jms.Connection;
import jakarta.jms.JMSException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import org.apache.activemq.ActiveMQConnection;
import org.apache.activemq.ActiveMQConnectionFactory;
import org.apache.activemq.ActiveMQPrefetchPolicy;
import org.apache.activemq.RedeliveryPolicy;

/**
 * Opens the OpenWire connections of the driver. Every dial builds its own client factory, so the account and the TLS
 * material are asked for again each time and a rotation reaches the next connection and leaves the open ones alone.
 *
 * <ul>
 *   <li>The client's own reconnection is not used: the address is a single {@code tcp://} or {@code ssl://} endpoint,
 *       a lost connection is reported to the driver, and the driver's link supervisor dials again, on the node that
 *       served last and then the others.
 *   <li>Object messages are never deserialized: no package is trusted, and the driver never calls {@code
 *       getObject()}.
 *   <li>The client redelivers a rolled-back message at once and without a limit ({@code maximumRedeliveries=-1}), so
 *       it never poison-acknowledges a message of its own accord; what is dead-lettered is the caller's decision.
 * </ul>
 */
public final class OpenWireConnections {

    /** How long a connection may stay silent before it is declared lost; each side sends a keep-alive at half of it. */
    private static final Duration INACTIVITY = Duration.ofSeconds(10);

    private OpenWireConnections() {}

    /** The connection to {@code node}, started, for the account of the data plane. */
    public static ActiveMQConnection dial(ClusterContext cluster, NodeHandle node, int queuePrefetch)
            throws BrokerException {
        return dial(node, cluster.credentials(), cluster.options(), queuePrefetch);
    }

    /**
     * The connection to {@code node}, started.
     *
     * @param queuePrefetch the messages the broker may send a consumer ahead; 0 makes a consumer pull
     * @throws BrokerException the failure in the SDK's terms; nothing is sent when the dial fails
     */
    public static ActiveMQConnection dial(
            NodeHandle node, CredentialSource credentials, ConnectOptions options, int queuePrefetch)
            throws BrokerException {
        Endpoints.Endpoint endpoint = Endpoints.parse(node.openwire());
        Optional<TlsMaterial> tls = options.tls().current();
        Credentials account = credentials.forPlane(Plane.DATA);
        ActiveMQConnectionFactory factory = factory(endpoint, tls, options, queuePrefetch);
        ActiveMQConnection connection = null;
        try {
            connection = (ActiveMQConnection) create(factory, account);
            connection.start();
            return connection;
        } catch (JMSException | RuntimeException e) {
            close(connection);
            if (e instanceof BrokerException b) {
                throw b;
            }
            throw LinkErrors.failure(node.id(), e, Optional.empty());
        }
    }

    private static Connection create(ActiveMQConnectionFactory factory, Credentials account) throws JMSException {
        return switch (account) {
            case Credentials.UsernamePassword up ->
                factory.createConnection(up.username(), up.password().reveal());
            case Credentials.None none -> factory.createConnection();
            case Credentials.BearerToken token ->
                throw Refusals.invalid("ActiveMQ Classic accepts a username and password, or no credentials;"
                        + " it does not accept a bearer token.");
        };
    }

    static ActiveMQConnectionFactory factory(
            Endpoints.Endpoint endpoint, Optional<TlsMaterial> tls, ConnectOptions options, int queuePrefetch) {
        ActiveMQConnectionFactory factory = OpenWireTls.factory(
                uri(endpoint, tls, options.timeouts().connect()), endpoint.tls() ? tls : Optional.empty());
        factory.setTrustedPackages(List.of());
        factory.setTrustAllPackages(false);
        factory.setWatchTopicAdvisories(false);
        factory.setOptimizeAcknowledge(false);
        factory.setUseAsyncSend(false);
        factory.setNonBlockingRedelivery(false);
        factory.setSendTimeout(
                (int) Math.min(Integer.MAX_VALUE, options.timeouts().call().toMillis()));
        factory.setConnectResponseTimeout(
                (int) Math.min(Integer.MAX_VALUE, options.timeouts().connect().toMillis()));
        // A close on a broken connection must not wait out the client's default of fifteen seconds.
        factory.setCloseTimeout(2000);
        RedeliveryPolicy redelivery = factory.getRedeliveryPolicy();
        redelivery.setMaximumRedeliveries(RedeliveryPolicy.NO_MAXIMUM_REDELIVERIES);
        redelivery.setInitialRedeliveryDelay(0);
        redelivery.setRedeliveryDelay(0);
        redelivery.setUseExponentialBackOff(false);
        ActiveMQPrefetchPolicy prefetch = factory.getPrefetchPolicy();
        prefetch.setQueuePrefetch(queuePrefetch);
        return factory;
    }

    /** The address the client dials: the endpoint, with the connect timeout and the material's options. */
    static String uri(Endpoints.Endpoint endpoint, Optional<TlsMaterial> tls, Duration connectTimeout) {
        List<String> query = new ArrayList<>();
        query.add("connectionTimeout=" + Math.max(1, connectTimeout.toMillis()));
        // A silent link (a cut, not a refusal) is found by the client's inactivity monitor: the default of thirty
        // seconds leaves it up to a minute to report the loss, so the link supervisor starts late.
        query.add("wireFormat.maxInactivityDuration=" + INACTIVITY.toMillis());
        query.add("wireFormat.maxInactivityDurationInitalDelay=" + INACTIVITY.toMillis());
        query.addAll(OpenWireTls.uriOptions(endpoint.tls(), tls));
        return endpoint.address() + "?" + String.join("&", query);
    }

    private static void close(Connection connection) {
        if (connection != null) {
            try {
                connection.close();
            } catch (JMSException | RuntimeException e) {
                // the connection never opened or is already broken; nothing is left to release
            }
        }
    }
}
