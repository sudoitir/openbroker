package io.github.sudoitir.openbroker.activemq;

import io.github.sudoitir.openbroker.ClusterSpec;
import io.github.sudoitir.openbroker.ConnectOptions;
import io.github.sudoitir.openbroker.ConnectRequest;
import io.github.sudoitir.openbroker.CredentialSource;
import io.github.sudoitir.openbroker.Credentials;
import io.github.sudoitir.openbroker.Endpoint;
import io.github.sudoitir.openbroker.NodeId;
import io.github.sudoitir.openbroker.NodeSpec;
import io.github.sudoitir.openbroker.Plane;
import io.github.sudoitir.openbroker.TlsMaterial;
import io.github.sudoitir.openbroker.TlsProvider;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.images.builder.Transferable;
import org.testcontainers.utility.MountableFile;

/**
 * The ActiveMQ Classic broker the integration tests run against, of the image the build names ({@code
 * activemq.image}): the image's console opened to the test host, an account {@code admin} that may do everything,
 * an account {@code restricted} that may use only {@code tck.*} and is not a console administrator, a Jolokia policy
 * that admits any origin and every broker operation, and a TLS connector with the certificate {@link TestPki} makes.
 * The configuration is in {@code src/test/resources/activemq}.
 *
 * <p>The images differ: 5.18 keeps the console's accounts in {@code jetty-realm.properties} and admits any of them
 * to Jolokia; 6.x uses the broker's {@code users.properties} and {@code groups.properties}, admits only {@code
 * admins} to Jolokia, and admits only loopback clients unless {@code jetty/jetty-security.xml} widens that. Both
 * images start the console on {@code 0.0.0.0} ({@code -Djetty.host}).
 */
final class TestBroker {

    static final String USER = "admin";
    static final String PASSWORD = "admin";
    static final String RESTRICTED_USER = "restricted";
    static final String RESTRICTED_PASSWORD = "restricted";

    static final int OPENWIRE = 61616;
    static final int OPENWIRE_TLS = 61617;
    static final int CONSOLE = 8161;

    private static final String CONF = "/opt/apache-activemq/conf/";

    private TestBroker() {}

    /** The image the build names. */
    static String image() {
        return System.getProperty("activemq.image", "apache/activemq:6.4.0");
    }

    /** Whether {@code image} is a 5.x broker, whose console is configured differently. */
    static boolean isFive(String image) {
        int colon = image.lastIndexOf(':');
        return colon >= 0 && image.substring(colon + 1).startsWith("5.");
    }

    /** A broker of the image the build names, not yet started, with the certificates of {@code pki}. */
    static GenericContainer<?> container(TestPki pki) {
        return container(image(), pki);
    }

    static GenericContainer<?> container(String image, TestPki pki) {
        return container(image, pki, "localhost", "");
    }

    /**
     * A broker named {@code brokerName} whose configuration holds {@code networkConnectors}, the XML of a {@code
     * networkConnectors} element or nothing.
     */
    static GenericContainer<?> container(String image, TestPki pki, String brokerName, String networkConnectors) {
        boolean five = isFive(image);
        String activemqXml = configuration(image, brokerName, networkConnectors);
        GenericContainer<?> broker = new GenericContainer<>(image)
                .withExposedPorts(OPENWIRE, OPENWIRE_TLS, CONSOLE)
                .withCopyToContainer(Transferable.of(activemqXml, 0644), CONF + "activemq.xml")
                .withCopyFileToContainer(readable("activemq/users.properties"), CONF + "users.properties")
                .withCopyFileToContainer(readable("activemq/groups.properties"), CONF + "groups.properties")
                .withCopyFileToContainer(readable("activemq/jolokia-access.xml"), CONF + "jolokia-access.xml")
                .withCopyFileToContainer(
                        MountableFile.forHostPath(pki.file("broker.p12"), 0644), CONF + "tls/broker.p12")
                .withCopyFileToContainer(
                        MountableFile.forHostPath(pki.file("broker-trust.p12"), 0644), CONF + "tls/broker-trust.p12")
                // Unauthenticated, the console answers 401 once Jolokia is deployed; on both images.
                .waitingFor(Wait.forHttp("/api/jolokia/")
                        .forPort(CONSOLE)
                        .forStatusCode(401)
                        .withStartupTimeout(Duration.ofMinutes(2)));
        if (five) {
            broker.withCopyFileToContainer(
                    readable("activemq/jetty-realm.properties"), CONF + "jetty-realm.properties");
        } else {
            broker.withCopyFileToContainer(readable("activemq/jetty-security.xml"), CONF + "jetty/jetty-security.xml");
        }
        return broker;
    }

    /** The broker configuration for {@code image}, with the placeholders of the template filled in. */
    static String configuration(String image, String brokerName, String networkConnectors) {
        return resource("activemq/activemq.xml")
                .replace("@JETTY_IMPORT@", isFive(image) ? "jetty.xml" : "jetty-spring.xml")
                .replace("@BROKER_NAME@", brokerName)
                .replace("@NETWORK_CONNECTORS@", networkConnectors);
    }

    /** A request for the broker as {@code user}, on the plain connector, with its Jolokia endpoint. */
    static ConnectRequest request(GenericContainer<?> broker, String user, String password) {
        return request(List.of(node(broker, "primary", true, false)), user, password, ConnectOptions.defaults());
    }

    /** A request for the broker as {@code user}, on the plain connector, without a management endpoint. */
    static ConnectRequest dataOnly(GenericContainer<?> broker, String user, String password) {
        return request(List.of(node(broker, "primary", false, false)), user, password, ConnectOptions.defaults());
    }

    /** A request through the TLS connector, trusting the test authority; verification follows {@code tls}. */
    static ConnectRequest tls(GenericContainer<?> broker, TlsProvider tls) {
        return request(
                List.of(node(broker, "primary", true, true)),
                USER,
                PASSWORD,
                ConnectOptions.defaults().withTls(tls));
    }

    /** TLS material that trusts the test authority; its certificate names {@code localhost} and {@code 127.0.0.1}. */
    static TlsMaterial material(TestPki pki, String id, boolean hostnameVerification) {
        return new TlsMaterial(id, pki.context(false), hostnameVerification, List.of(), List.of());
    }

    static ConnectRequest request(List<NodeSpec> nodes, String user, String password, ConnectOptions options) {
        return new ConnectRequest(
                ActiveMqDriver.SYSTEM,
                ClusterSpec.ofNodes(nodes),
                CredentialSource.of(Credentials.usernamePassword(user, password)),
                options);
    }

    /** The node {@code id} of {@code broker}: its OpenWire connector, and its Jolokia agent when asked for. */
    static NodeSpec node(GenericContainer<?> broker, String id, boolean management, boolean tls) {
        String host = broker.getHost();
        List<Endpoint> endpoints = new ArrayList<>();
        endpoints.add(Endpoint.of(
                Plane.DATA,
                ActiveMqOptions.OPENWIRE,
                (tls ? "ssl://" : "tcp://") + host + ":" + broker.getMappedPort(tls ? OPENWIRE_TLS : OPENWIRE)));
        if (management) {
            endpoints.add(Endpoint.of(Plane.MANAGEMENT, ActiveMqOptions.JOLOKIA, jolokiaUrl(broker)));
        }
        return new NodeSpec(NodeId.of(id), endpoints);
    }

    /** The broker's Jolokia agent, as the test host reaches it. */
    static String jolokiaUrl(GenericContainer<?> broker) {
        return "http://" + broker.getHost() + ":" + broker.getMappedPort(CONSOLE) + "/api/jolokia";
    }

    private static MountableFile readable(String resource) {
        return MountableFile.forClasspathResource(resource, 0644);
    }

    private static String resource(String name) {
        try (InputStream in = TestBroker.class.getClassLoader().getResourceAsStream(name)) {
            if (in == null) {
                throw new IllegalStateException("No test resource " + name);
            }
            return new String(in.readAllBytes(), StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
