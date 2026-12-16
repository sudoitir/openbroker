package io.github.sudoitir.openbroker.activemq;

import com.github.dockerjava.api.model.Bind;
import com.github.dockerjava.api.model.ExposedPort;
import com.github.dockerjava.api.model.PortBinding;
import com.github.dockerjava.api.model.Ports;
import com.github.dockerjava.api.model.Volume;
import io.github.sudoitir.openbroker.Endpoint;
import io.github.sudoitir.openbroker.NodeId;
import io.github.sudoitir.openbroker.NodeSpec;
import io.github.sudoitir.openbroker.Plane;
import jakarta.jms.Connection;
import jakarta.jms.JMSException;
import java.io.IOException;
import java.io.InputStream;
import java.net.HttpURLConnection;
import java.net.ServerSocket;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import org.apache.activemq.ActiveMQConnectionFactory;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.startupcheck.OneShotStartupCheckStrategy;
import org.testcontainers.containers.wait.strategy.AbstractWaitStrategy;
import org.testcontainers.images.builder.Transferable;

/**
 * One ActiveMQ Classic broker of the chaos tests, published on host ports that stay the same while the broker is killed
 * and started. A cut pauses the container: its sockets stay open and say nothing, so a client sees a silent link and not
 * a refused one. A broker of a shared-store pair keeps its store on a Docker volume the pair shares; the one that holds
 * the store's lock serves, and the other opens no transport connector until it does.
 */
final class ChaosBroker {

    private static final int OPENWIRE = 61616;
    private static final int CONSOLE = 8161;
    private static final String SHARED = "/shared";
    private static final String CONF = "/opt/apache-activemq/conf/";

    private final NodeId id;
    private final GenericContainer<?> container;
    private final int openwirePort;
    private final int consolePort;

    private ChaosBroker(NodeId id, GenericContainer<?> container, int openwirePort, int consolePort) {
        this.id = id;
        this.container = container;
        this.openwirePort = openwirePort;
        this.consolePort = consolePort;
    }

    /**
     * Starts a broker.
     *
     * @param volume a named Docker volume that holds the store, shared with the pair; empty for the container's own
     * @param serving whether the broker is expected to serve at once; a standby is given time to reach its lock
     */
    static ChaosBroker start(NodeId id, Optional<String> volume, boolean serving) {
        int openwirePort = freePort();
        int consolePort = freePort();
        int tlsPort = freePort();
        String xml = read("activemq/activemq.xml")
                .replace("@JETTY_IMPORT@", TestBroker.isFive(TestBroker.image()) ? "jetty.xml" : "jetty-spring.xml")
                .replace(
                        "${activemq.data}/kahadb", volume.isPresent() ? SHARED + "/kahadb" : "${activemq.data}/kahadb");
        GenericContainer<?> container = TestBroker.container(new TestPki())
                .withCopyToContainer(Transferable.of(xml, 0644), CONF + "activemq.xml")
                .withCreateContainerCmdModifier(cmd -> {
                    var host = cmd.getHostConfig()
                            .withPortBindings(
                                    new PortBinding(Ports.Binding.bindPort(openwirePort), new ExposedPort(OPENWIRE)),
                                    new PortBinding(Ports.Binding.bindPort(consolePort), new ExposedPort(CONSOLE)),
                                    // Testcontainers waits until every exposed port is bound, the TLS one too.
                                    new PortBinding(
                                            Ports.Binding.bindPort(tlsPort), new ExposedPort(TestBroker.OPENWIRE_TLS)));
                    volume.ifPresent(name -> host.withBinds(new Bind(name, new Volume(SHARED))));
                })
                .waitingFor(new AbstractWaitStrategy() {
                    @Override
                    protected void waitUntilReady() {
                        if (serving) {
                            awaitServing(openwirePort, Duration.ofSeconds(120));
                            awaitConsole(consolePort, Duration.ofSeconds(120));
                        } else {
                            // A standby opens no connector until it holds the lock: there is nothing to probe.
                            sleep(10_000);
                        }
                    }
                });
        container.start();
        return new ChaosBroker(id, container, openwirePort, consolePort);
    }

    /**
     * Makes the volume writable by the broker's user: a new volume belongs to root, and the image runs as a user of its
     * own.
     */
    static void prepareVolume(String volume) {
        try (GenericContainer<?> chmod = new GenericContainer<>(TestBroker.image())
                .withCreateContainerCmdModifier(cmd -> {
                    cmd.withUser("root").withEntrypoint("chmod").withCmd("777", SHARED);
                    cmd.getHostConfig().withBinds(new Bind(volume, new Volume(SHARED)));
                })
                .withStartupCheckStrategy(new OneShotStartupCheckStrategy())) {
            chmod.start();
        }
    }

    NodeId id() {
        return id;
    }

    /** The node as a connection names it: Jolokia and OpenWire on the published ports. */
    NodeSpec spec(String host) {
        return new NodeSpec(
                id,
                List.of(
                        Endpoint.of(
                                Plane.MANAGEMENT,
                                ActiveMqOptions.JOLOKIA,
                                "http://" + host + ":" + consolePort + "/api/jolokia"),
                        Endpoint.of(Plane.DATA, ActiveMqOptions.OPENWIRE, "tcp://" + host + ":" + openwirePort)));
    }

    boolean running() {
        return Boolean.TRUE.equals(
                container.getCurrentContainerInfo().getState().getRunning());
    }

    private boolean paused() {
        return Boolean.TRUE.equals(
                container.getCurrentContainerInfo().getState().getPaused());
    }

    /** Kills the process with SIGKILL, as a crash does. */
    void kill() {
        if (paused()) {
            heal();
        }
        if (running()) {
            container
                    .getDockerClient()
                    .killContainerCmd(container.getContainerId())
                    .exec();
        }
    }

    /** Starts a killed broker again, with its data, and waits until it serves or, as a standby, has had time to try. */
    void start(boolean serving) {
        if (running()) {
            return;
        }
        container
                .getDockerClient()
                .startContainerCmd(container.getContainerId())
                .exec();
        if (serving) {
            awaitServing(openwirePort, Duration.ofSeconds(120));
            awaitConsole(consolePort, Duration.ofSeconds(120));
        } else {
            sleep(10_000);
        }
    }

    /** Holds all traffic of the broker: its sockets stay open and silent. */
    void cut() {
        if (running() && !paused()) {
            container
                    .getDockerClient()
                    .pauseContainerCmd(container.getContainerId())
                    .exec();
        }
    }

    void heal() {
        if (paused()) {
            container
                    .getDockerClient()
                    .unpauseContainerCmd(container.getContainerId())
                    .exec();
        }
    }

    void stop() {
        container.stop();
    }

    /** Waits until an OpenWire connection with the administrator's account is accepted on {@code port}. */
    private static void awaitServing(int port, Duration timeout) {
        long deadline = System.nanoTime() + timeout.toNanos();
        ActiveMQConnectionFactory factory =
                new ActiveMQConnectionFactory("tcp://localhost:" + port + "?connectionTimeout=2000");
        factory.setWatchTopicAdvisories(false);
        while (true) {
            try (Connection connection = factory.createConnection(TestBroker.USER, TestBroker.PASSWORD)) {
                connection.start();
                return;
            } catch (JMSException e) {
                if (System.nanoTime() > deadline) {
                    throw new IllegalStateException("The broker did not serve on port " + port, e);
                }
                sleep(500);
            }
        }
    }

    /** Waits until the console answers on {@code port}: it starts after the transport, and Jolokia lives in it. */
    private static void awaitConsole(int port, Duration timeout) {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (true) {
            try {
                HttpURLConnection http = (HttpURLConnection) URI.create("http://localhost:" + port + "/api/jolokia/")
                        .toURL()
                        .openConnection();
                http.setConnectTimeout(2000);
                http.setReadTimeout(2000);
                try {
                    // Unauthenticated, the console answers 401 once Jolokia is deployed.
                    if (http.getResponseCode() == 401) {
                        return;
                    }
                } finally {
                    http.disconnect();
                }
            } catch (IOException e) {
                if (System.nanoTime() > deadline) {
                    throw new IllegalStateException("The console did not answer on port " + port, e);
                }
            }
            sleep(500);
        }
    }

    private static int freePort() {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        } catch (IOException e) {
            throw new IllegalStateException("No free port", e);
        }
    }

    private static String read(String resource) {
        try (InputStream in = ChaosBroker.class.getClassLoader().getResourceAsStream(resource)) {
            return new String(in.readAllBytes(), StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new IllegalStateException(e);
        }
    }

    private static void sleep(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }
}
