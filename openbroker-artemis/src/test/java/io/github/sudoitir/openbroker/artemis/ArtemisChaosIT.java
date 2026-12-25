package io.github.sudoitir.openbroker.artemis;

import static org.assertj.core.api.Assertions.assertThat;

import eu.rekawek.toxiproxy.Proxy;
import eu.rekawek.toxiproxy.ToxiproxyClient;
import io.github.sudoitir.openbroker.BrokerDrivers;
import io.github.sudoitir.openbroker.BrokerException;
import io.github.sudoitir.openbroker.ClusterConnection;
import io.github.sudoitir.openbroker.ClusterSpec;
import io.github.sudoitir.openbroker.ConnectOptions;
import io.github.sudoitir.openbroker.ConnectRequest;
import io.github.sudoitir.openbroker.CredentialSource;
import io.github.sudoitir.openbroker.Credentials;
import io.github.sudoitir.openbroker.NodeId;
import io.github.sudoitir.openbroker.NodeSpec;
import io.github.sudoitir.openbroker.Timeouts;
import io.github.sudoitir.openbroker.messaging.BulkEnd;
import io.github.sudoitir.openbroker.messaging.BulkOutcome;
import io.github.sudoitir.openbroker.messaging.Count;
import io.github.sudoitir.openbroker.messaging.MessageAction;
import io.github.sudoitir.openbroker.messaging.MessageBody;
import io.github.sudoitir.openbroker.messaging.MessageFilter;
import io.github.sudoitir.openbroker.messaging.OutboundMessage;
import io.github.sudoitir.openbroker.messaging.Selection;
import io.github.sudoitir.openbroker.messaging.SendTarget;
import io.github.sudoitir.openbroker.messaging.Sender;
import io.github.sudoitir.openbroker.messaging.SenderOptions;
import io.github.sudoitir.openbroker.model.Attributes;
import io.github.sudoitir.openbroker.model.KindId;
import io.github.sudoitir.openbroker.model.ResourceId;
import io.github.sudoitir.openbroker.model.ResourcePath;
import io.github.sudoitir.openbroker.model.Scope;
import io.github.sudoitir.openbroker.model.StandardAttributes;
import io.github.sudoitir.openbroker.operation.Operation;
import io.github.sudoitir.openbroker.spi.BrokerDriver;
import io.github.sudoitir.openbroker.tck.ChaosTck;
import io.github.sudoitir.openbroker.tck.TckChaos;
import io.github.sudoitir.openbroker.tck.TckEnvironment;
import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.Network;
import org.testcontainers.toxiproxy.ToxiproxyContainer;

/**
 * The chaos TCK against Artemis: one broker for the kill and partition cases, and a shared-store
 * primary and backup, on a Docker volume that holds their journal, for the failover cases. Every
 * broker sits behind Toxiproxy on its Core port; the proxy port outlives a kill and start of the
 * broker, and a cut holds the traffic. The image is the build's {@code artemis.image}.
 *
 * <p>A pair that a case has disturbed is replaced by a fresh one for the next case that uses it.
 */
class ArtemisChaosIT extends ChaosTck {

    private static final NodeId SINGLE = NodeId.of("single");
    private static final NodeId PRIMARY = NodeId.of("primary");
    private static final NodeId BACKUP = NodeId.of("backup");
    private static final int FIRST_PROXY_PORT = 8666;
    private static final int PROXY_PORTS = 64;
    private static final int CORE = 61616;
    private static final int CONSOLE = 8161;

    private static final String PRIMARY_POLICY = policy("primary", "");
    private static final String BACKUP_POLICY = policy("backup", "<allow-failback>true</allow-failback>");
    private static final String PRIMARY_LIVE = "AMQ221007";
    private static final String BACKUP_WAITING = "AMQ221109";

    private static Network network;
    private static ToxiproxyContainer toxiproxy;
    private static ToxiproxyClient proxies;
    private static int nextProxyPort = FIRST_PROXY_PORT;
    private static int generation;
    private static ChaosBroker single;
    private static String pairVolume;
    private static ChaosBroker primary;
    private static ChaosBroker backup;
    private static boolean pairDisturbed;

    @BeforeAll
    static void startProxy() {
        network = Network.newNetwork();
        int[] ports = new int[PROXY_PORTS + 1];
        ports[0] = 8474;
        for (int i = 0; i < PROXY_PORTS; i++) {
            ports[i + 1] = FIRST_PROXY_PORT + i;
        }
        toxiproxy = new ToxiproxyContainer(System.getProperty("toxiproxy.image", "ghcr.io/shopify/toxiproxy:2.12.0"))
                .withNetwork(network)
                .withExposedPorts(Arrays.stream(ports).boxed().toArray(Integer[]::new));
        toxiproxy.start();
        proxies = new ToxiproxyClient(toxiproxy.getHost(), toxiproxy.getControlPort());
        single = broker(SINGLE, "single", Optional.empty(), "", "Artemis Console available");
    }

    @AfterAll
    static void stop() {
        stopPair();
        if (single != null) {
            single.stop();
        }
        toxiproxy.stop();
        network.close();
    }

    @Override
    protected TckEnvironment environment() {
        return new TckEnvironment() {
            @Override
            public BrokerDriver driver() {
                return new ArtemisDriver();
            }

            @Override
            public ConnectRequest request() {
                return ArtemisChaosIT.request(List.of(single.spec(toxiproxy.getHost())));
            }

            @Override
            public ConnectRequest requestWithWrongPassword(String wrongPassword) {
                throw new UnsupportedOperationException("The chaos broker has no security");
            }

            @Override
            public KindId subscriptionKind() {
                return ArtemisKinds.QUEUE;
            }

            @Override
            public ResourceId subscriptionId(String name) {
                return new ResourceId(ArtemisKinds.QUEUE, ResourcePath.of(name));
            }

            @Override
            public Attributes subscriptionAttributes(String name) {
                return Attributes.builder()
                        .put(StandardAttributes.DURABLE, true)
                        .build();
            }

            @Override
            public MessageFilter nativeEquals(String name, String value) {
                return ArtemisFilters.selector(name + " = '" + value.replace("'", "''") + "'");
            }

            @Override
            public String nativeDialect() {
                return ArtemisFilters.DIALECT;
            }
        };
    }

    @Override
    protected TckChaos chaos() {
        single.heal();
        single.start();
        return new TckChaos() {
            @Override
            public ConnectRequest request() {
                return ArtemisChaosIT.request(List.of(single.spec(toxiproxy.getHost())));
            }

            @Override
            public ConnectRequest haRequest() {
                ensurePair();
                return ArtemisChaosIT.request(
                        List.of(primary.spec(toxiproxy.getHost()), backup.spec(toxiproxy.getHost())));
            }

            @Override
            public NodeId node() {
                return SINGLE;
            }

            @Override
            public NodeId serving(ResourceId subscription) {
                return PRIMARY;
            }

            @Override
            public NodeId successor(ResourceId subscription) {
                return BACKUP;
            }

            @Override
            public void cut(NodeId node) {
                member(node).ifPresent(ChaosBroker::cut);
                disturbed(node);
            }

            @Override
            public void heal(NodeId node) {
                member(node).ifPresent(ChaosBroker::heal);
            }

            @Override
            public void kill(NodeId node) {
                member(node).ifPresent(ChaosBroker::kill);
                disturbed(node);
            }

            @Override
            public void start(NodeId node) {
                member(node).ifPresent(ChaosBroker::start);
            }
        };
    }

    /** The broker moves one message in one step, so a fail-over in between leaves each in one of the queues, once. */
    @Test
    void aMoveCutShortByAFailOverKeepsEveryMessageOnce() throws Exception {
        int count = 5_000;
        ResourceId source = new ResourceId(ArtemisKinds.QUEUE, ResourcePath.of("chaos.move.source"));
        ResourceId target = new ResourceId(ArtemisKinds.QUEUE, ResourcePath.of("chaos.move.target"));
        ensurePair();
        ConnectRequest pair = request(
                List.of(primary.spec(toxiproxy.getHost()), backup.spec(toxiproxy.getHost())),
                Timeouts.fixed(Duration.ofSeconds(2), Duration.ofSeconds(60)));
        try (BrokerDrivers drivers = BrokerDrivers.of(List.of(new ArtemisDriver()));
                ClusterConnection connection = drivers.connect(pair)) {
            for (ResourceId queue : List.of(source, target)) {
                connection
                        .operations()
                        .execute(
                                queue,
                                new Operation.Create(environment().subscriptionAttributes(queue.name())),
                                Scope.node(PRIMARY))
                        .orThrow();
            }
            try (Sender sender = connection
                    .transport()
                    .orElseThrow()
                    .sender(SendTarget.subscription(source), Scope.whole(), SenderOptions.defaults())) {
                for (int i = 0; i < count; i++) {
                    sender.send(OutboundMessage.of(MessageBody.of(new byte[16])));
                }
            }

            CompletableFuture<BulkOutcome> move = CompletableFuture.supplyAsync(() -> connection
                    .messages()
                    .bulk(source, Scope.node(PRIMARY), Selection.first(count), new MessageAction.Move(target))
                    .orThrow());
            while (ready(connection, target, PRIMARY) < 100) {
                assertThat(move).isNotDone();
            }
            primary.kill();
            pairDisturbed = true;
            BulkOutcome outcome = move.get(2, TimeUnit.MINUTES);

            assertThat(outcome.done()).isBetween(100L, count - 1L);
            assertThat(outcome.end()).isNotEqualTo(BulkEnd.COMPLETE);
            assertThat(outcome.mayRepeat()).isFalse();
            // The backup answers for its queues while it still loads their messages from the journal.
            Instant latest = Instant.now().plusSeconds(120);
            long moved = ready(connection, target, BACKUP);
            long left = ready(connection, source, BACKUP);
            while (moved + left < count && Instant.now().isBefore(latest)) {
                Thread.sleep(500);
                moved = ready(connection, target, BACKUP);
                left = ready(connection, source, BACKUP);
            }
            assertThat(moved + left).as(moved + " moved, " + left + " left").isEqualTo(count);
            assertThat(moved).isBetween(outcome.done(), outcome.done() + outcome.unknown());
        }
    }

    /** How many messages the queue has on the node, or -1 while the node does not serve it. */
    private static long ready(ClusterConnection connection, ResourceId queue, NodeId node) {
        try {
            return connection
                                    .messages()
                                    .count(queue, Scope.node(node), Optional.empty())
                                    .orThrow()
                                    .count()
                            instanceof Count.Exact(long value)
                    ? value
                    : -1;
        } catch (BrokerException e) {
            return -1;
        }
    }

    private static Optional<ChaosBroker> member(NodeId node) {
        if (node.equals(SINGLE)) {
            return Optional.of(single);
        }
        if (node.equals(PRIMARY)) {
            return Optional.ofNullable(primary);
        }
        return Optional.ofNullable(backup);
    }

    private static void disturbed(NodeId node) {
        if (!node.equals(SINGLE)) {
            pairDisturbed = true;
        }
    }

    /** A pair that is up, with the primary serving and the backup waiting; a disturbed one is replaced. */
    private static void ensurePair() {
        if (primary != null && !pairDisturbed) {
            return;
        }
        stopPair();
        generation++;
        pairVolume = "openbroker-chaos-" + UUID.randomUUID();
        ChaosBroker.prepareVolume(pairVolume);
        primary = broker(PRIMARY, "primary-" + generation, Optional.of(pairVolume), PRIMARY_POLICY, PRIMARY_LIVE);
        backup = broker(BACKUP, "backup-" + generation, Optional.of(pairVolume), BACKUP_POLICY, BACKUP_WAITING);
        pairDisturbed = false;
    }

    private static void stopPair() {
        if (backup != null) {
            backup.stop();
        }
        if (primary != null) {
            primary.stop();
        }
        if (pairVolume != null) {
            toxiproxy.getDockerClient().removeVolumeCmd(pairVolume).exec();
        }
        primary = null;
        backup = null;
        pairVolume = null;
    }

    private static ChaosBroker broker(NodeId id, String alias, Optional<String> volume, String haPolicy, String ready) {
        int listen = nextProxyPort++;
        int consoleListen = nextProxyPort++;
        if (consoleListen >= FIRST_PROXY_PORT + PROXY_PORTS) {
            throw new IllegalStateException("The Toxiproxy container exposes no more ports");
        }
        try {
            Proxy proxy = proxies.createProxy(alias, "0.0.0.0:" + listen, alias + ":" + CORE);
            Proxy consoleProxy =
                    proxies.createProxy(alias + "-console", "0.0.0.0:" + consoleListen, alias + ":" + CONSOLE);
            return ChaosBroker.start(
                    id,
                    alias,
                    network,
                    volume,
                    haPolicy,
                    ready,
                    proxy,
                    consoleProxy,
                    toxiproxy.getHost(),
                    toxiproxy.getMappedPort(listen),
                    toxiproxy.getMappedPort(consoleListen));
        } catch (IOException e) {
            throw new IllegalStateException("Cannot proxy " + alias, e);
        }
    }

    private static ConnectRequest request(List<NodeSpec> nodes) {
        return request(nodes, Timeouts.fixed(Duration.ofSeconds(1), Duration.ofSeconds(2)));
    }

    private static ConnectRequest request(List<NodeSpec> nodes, Timeouts timeouts) {
        return new ConnectRequest(
                "artemis",
                ClusterSpec.ofNodes(nodes),
                CredentialSource.of(Credentials.usernamePassword("artemis", "artemis")),
                ConnectOptions.defaults().withTimeouts(timeouts));
    }

    private static String policy(String role, String extra) {
        return "<ha-policy><shared-store><" + role + "><failover-on-shutdown>true</failover-on-shutdown>" + extra + "</"
                + role + "></shared-store></ha-policy>";
    }
}
