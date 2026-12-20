package io.github.sudoitir.openbroker.activemq;

import io.github.sudoitir.openbroker.ClusterSpec;
import io.github.sudoitir.openbroker.ConnectOptions;
import io.github.sudoitir.openbroker.ConnectRequest;
import io.github.sudoitir.openbroker.CredentialSource;
import io.github.sudoitir.openbroker.Credentials;
import io.github.sudoitir.openbroker.NodeId;
import io.github.sudoitir.openbroker.NodeSpec;
import io.github.sudoitir.openbroker.Timeouts;
import io.github.sudoitir.openbroker.messaging.MessageFilter;
import io.github.sudoitir.openbroker.model.Attributes;
import io.github.sudoitir.openbroker.model.KindId;
import io.github.sudoitir.openbroker.model.ResourceId;
import io.github.sudoitir.openbroker.model.ResourcePath;
import io.github.sudoitir.openbroker.model.StandardAttributes;
import io.github.sudoitir.openbroker.spi.BrokerDriver;
import io.github.sudoitir.openbroker.tck.ChaosTck;
import io.github.sudoitir.openbroker.tck.TckChaos;
import io.github.sudoitir.openbroker.tck.TckEnvironment;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.stream.Collectors;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.testcontainers.DockerClientFactory;

/**
 * The chaos TCK against ActiveMQ Classic: one broker for the kill and partition cases, and a shared-store pair on a
 * Docker volume that holds their KahaDB store, for the failover cases. The broker that holds the store's lock serves;
 * the other opens no transport connector until it does, so the driver finds the serving node by dialling each declared
 * node. Every broker is published on host ports that outlive a kill and start; a cut pauses the container. The image
 * is the build's {@code activemq.image}.
 *
 * <p>A pair that a case has disturbed is replaced by a fresh one for the next case that uses it.
 */
class ActiveMqChaosIT extends ChaosTck {

    private static final NodeId SINGLE = NodeId.of("single");
    private static final NodeId PRIMARY = NodeId.of("primary");
    private static final NodeId BACKUP = NodeId.of("backup");
    private static final String HOST = "localhost";

    private static ChaosBroker single;
    private static String pairVolume;
    private static ChaosBroker primary;
    private static ChaosBroker backup;
    private static boolean pairDisturbed;

    @BeforeAll
    static void startSingle() {
        single = ChaosBroker.start(SINGLE, Optional.empty(), true);
    }

    @AfterAll
    static void stop() {
        stopPair();
        if (single != null) {
            single.stop();
        }
    }

    @Override
    protected TckEnvironment environment() {
        return new TckEnvironment() {
            @Override
            public BrokerDriver driver() {
                return new ActiveMqDriver();
            }

            @Override
            public ConnectRequest request() {
                return ActiveMqChaosIT.request(List.of(single.spec(HOST)));
            }

            @Override
            public ConnectRequest requestWithWrongPassword(String wrongPassword) {
                throw new UnsupportedOperationException("The chaos broker is reached with the administrator only");
            }

            @Override
            public KindId subscriptionKind() {
                return ActiveMqKinds.QUEUE;
            }

            @Override
            public ResourceId subscriptionId(String name) {
                return new ResourceId(ActiveMqKinds.QUEUE, ResourcePath.of(name));
            }

            @Override
            public Attributes subscriptionAttributes(String name) {
                return Attributes.builder()
                        .put(StandardAttributes.DURABLE, true)
                        .build();
            }

            @Override
            public MessageFilter nativeEquals(String name, String value) {
                return ActiveMqFilters.selector(name + " = '" + value.replace("'", "''") + "'");
            }

            @Override
            public String nativeDialect() {
                return ActiveMqFilters.DIALECT;
            }
        };
    }

    @Override
    protected TckChaos chaos() {
        single.heal();
        single.start(true);
        return new TckChaos() {
            @Override
            public ConnectRequest request() {
                return ActiveMqChaosIT.request(List.of(single.spec(HOST)));
            }

            @Override
            public ConnectRequest haRequest() {
                ensurePair();
                return ActiveMqChaosIT.request(List.of(primary.spec(HOST), backup.spec(HOST)));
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
                // A member that starts again finds the other holding the lock, so only the single broker serves at
                // once.
                member(node).ifPresent(broker -> broker.start(node.equals(SINGLE)));
            }
        };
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

    /** A pair that is up, with the primary serving and the backup waiting for the lock; a disturbed one is replaced. */
    private static void ensurePair() {
        if (primary != null && !pairDisturbed) {
            return;
        }
        stopPair();
        pairVolume = "openbroker-chaos-" + UUID.randomUUID();
        ChaosBroker.prepareVolume(pairVolume);
        primary = ChaosBroker.start(PRIMARY, Optional.of(pairVolume), true);
        backup = ChaosBroker.start(BACKUP, Optional.of(pairVolume), false);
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
            try {
                DockerClientFactory.instance()
                        .client()
                        .removeVolumeCmd(pairVolume)
                        .exec();
            } catch (RuntimeException ignored) {
                // The volume is removed with the next prune.
            }
        }
        primary = null;
        backup = null;
        pairVolume = null;
    }

    private static ConnectRequest request(List<NodeSpec> nodes) {
        return new ConnectRequest(
                ActiveMqDriver.SYSTEM,
                ClusterSpec.ofNodes(nodes)
                        .withOptions(Map.of(
                                ActiveMqOptions.STORE_GROUPS,
                                nodes.stream().map(n -> n.id().value()).collect(Collectors.joining(",")))),
                CredentialSource.of(Credentials.usernamePassword(TestBroker.USER, TestBroker.PASSWORD)),
                ConnectOptions.defaults().withTimeouts(Timeouts.fixed(Duration.ofSeconds(1), Duration.ofSeconds(2))));
    }
}
