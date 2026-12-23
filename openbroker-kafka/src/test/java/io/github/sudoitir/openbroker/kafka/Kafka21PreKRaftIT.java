package io.github.sudoitir.openbroker.kafka;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.sudoitir.openbroker.BrokerDrivers;
import io.github.sudoitir.openbroker.BrokerException;
import io.github.sudoitir.openbroker.ClusterConnection;
import io.github.sudoitir.openbroker.ClusterSpec;
import io.github.sudoitir.openbroker.ConnectOptions;
import io.github.sudoitir.openbroker.ConnectRequest;
import io.github.sudoitir.openbroker.CredentialSource;
import io.github.sudoitir.openbroker.Endpoint;
import io.github.sudoitir.openbroker.ErrorReasons;
import io.github.sudoitir.openbroker.NodeId;
import io.github.sudoitir.openbroker.Plane;
import io.github.sudoitir.openbroker.Status;
import io.github.sudoitir.openbroker.access.Assessment;
import io.github.sudoitir.openbroker.kafka.admin.KafkaAccess;
import io.github.sudoitir.openbroker.kafka.admin.KafkaKinds;
import io.github.sudoitir.openbroker.kafka.quota.ClientQuotas;
import io.github.sudoitir.openbroker.model.Attributes;
import io.github.sudoitir.openbroker.model.KindId;
import io.github.sudoitir.openbroker.model.PartitionId;
import io.github.sudoitir.openbroker.model.Resource;
import io.github.sudoitir.openbroker.model.ResourceId;
import io.github.sudoitir.openbroker.model.ResourcePath;
import io.github.sudoitir.openbroker.model.ResourceQuery;
import io.github.sudoitir.openbroker.model.Scope;
import io.github.sudoitir.openbroker.operation.Election;
import io.github.sudoitir.openbroker.operation.Operation;
import java.util.List;
import java.util.Map;
import org.apache.kafka.clients.admin.Admin;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.containers.wait.strategy.Wait;

/**
 * A Kafka 2.1 cluster (Confluent Platform 5.1), the oldest broker the driver supports, connects: it reports no
 * {@code metadata.version}, so its release is named from the API versions it serves (ADR-0051), and every feature it
 * lacks is declared with its cause and the release that has it. Nothing that needs a newer API is sent: a request for
 * one is refused by name. Topic create, delete and a partition increase use the same Admin calls as any cluster.
 */
class Kafka21PreKRaftIT {

    private static final String SETTING = KafkaKinds.CONFIG_PREFIX + "message.max.bytes";

    private static final String IMAGE = System.getProperty("kafka.21.image", "confluentinc/cp-kafka:5.1.4");

    private static final KindId HANGING_TRANSACTION = KindId.of("kafka.hanging-transaction");

    private static final KindId TRANSACTIONAL_ID = KindId.of("kafka.transactional-id");

    private static Network network;
    private static GenericContainer<?> zookeeper;
    private static ZooKeeperKafkaBroker broker;

    @BeforeAll
    static void start() {
        network = Network.newNetwork();
        zookeeper = new GenericContainer<>(IMAGE.replace("cp-kafka", "cp-zookeeper"))
                .withNetwork(network)
                .withNetworkAliases("zookeeper")
                .withEnv("ZOOKEEPER_CLIENT_PORT", "2181")
                .waitingFor(Wait.forLogMessage(".*binding to port.*", 1));
        zookeeper.start();
        broker = new ZooKeeperKafkaBroker(IMAGE, "kafka-1")
                .withSettings(Map.of(
                        "KAFKA_BROKER_ID", "1",
                        "KAFKA_ZOOKEEPER_CONNECT", "zookeeper:2181",
                        "KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR", "1"))
                .withNetwork(network)
                .withNetworkAliases("kafka-1");
        broker.start();
    }

    @AfterAll
    static void stop() {
        broker.stop();
        zookeeper.stop();
        network.close();
    }

    @Test
    void anElectionAReassignmentAndATopicSettingAreRefusedByNameAndNothingIsHalfApplied() {
        try (BrokerDrivers drivers = BrokerDrivers.load();
                ClusterConnection connection = connect(drivers);
                Admin admin = Admin.create(Map.of("bootstrap.servers", broker.getBootstrapServers()))) {
            String name = Kafka.unique("zk21new");
            ResourceId topic = new ResourceId(KafkaKinds.TOPIC, ResourcePath.of(name));
            ResourceId partition = new ResourceId(KafkaKinds.PARTITION, ResourcePath.of(name, "0"));
            connection
                    .operations()
                    .execute(
                            topic,
                            new Operation.Create(Attributes.builder()
                                    .putRaw(KafkaKinds.PARTITIONS, 1L)
                                    .putRaw(KafkaKinds.REPLICATION_FACTOR, 1L)
                                    .build()),
                            Scope.whole())
                    .orThrow();
            try {
                assertRefused(
                        () -> connection
                                .operations()
                                .execute(partition, new Operation.ElectLeader(Election.PREFERRED), Scope.whole())
                                .orThrow(),
                        "Kafka 2.2 or later");
                assertRefused(
                        () -> connection
                                .operations()
                                .execute(
                                        partition,
                                        new Operation.Reassign(
                                                Map.of(PartitionId.of("0"), List.of(NodeId.of("1"))),
                                                Attributes.builder()
                                                        .putRaw("replication.throttle.bytes_per_second", 1048576L)
                                                        .build()),
                                        Scope.whole())
                                .orThrow(),
                        "Kafka 2.4 or later");
                // A partition increase and a topic setting in one update: the setting needs Kafka 2.3, so nothing runs.
                assertRefused(
                        () -> connection
                                .operations()
                                .execute(
                                        topic,
                                        new Operation.Update(Attributes.builder()
                                                .putRaw(KafkaKinds.PARTITIONS, 2L)
                                                .putRaw(KafkaKinds.CONFIG_PREFIX + "retention.ms", "86400000")
                                                .build()),
                                        Scope.whole())
                                .orThrow(),
                        "Kafka 2.3 or later");
                assertThat(partitions(admin, name)).isEqualTo(1);
            } finally {
                connection
                        .operations()
                        .execute(topic, Operation.delete(), Scope.whole())
                        .orThrow();
            }
        }
    }

    private static void assertRefused(org.assertj.core.api.ThrowableAssert.ThrowingCallable call, String needs) {
        assertThatThrownBy(call).isInstanceOfSatisfying(BrokerException.class, e -> {
            assertThat(e.status()).isEqualTo(Status.UNIMPLEMENTED);
            assertThat(e.reason()).isEqualTo(ErrorReasons.UNSUPPORTED_VERSION);
            assertThat(e.getMessage()).contains(needs);
        });
    }

    @Test
    void aTopicThatNamesNeitherPartitionsNorReplicasTakesTheBrokersDefaults() {
        try (BrokerDrivers drivers = BrokerDrivers.load();
                ClusterConnection connection = connect(drivers);
                Admin admin = Admin.create(Map.of("bootstrap.servers", broker.getBootstrapServers()))) {
            String name = Kafka.unique("zk21defaults");
            ResourceId id = new ResourceId(KafkaKinds.TOPIC, ResourcePath.of(name));

            // Kafka before 2.4 cannot be told to use its defaults, so the driver reads them and sends them.
            connection
                    .operations()
                    .execute(id, new Operation.Create(Attributes.empty()), Scope.whole())
                    .orThrow();
            try {
                assertThat(partitions(admin, name)).isEqualTo(1);
            } finally {
                connection
                        .operations()
                        .execute(id, Operation.delete(), Scope.whole())
                        .orThrow();
            }
        }
    }

    private static ClusterSpec spec() {
        return new ClusterSpec(
                List.of(),
                List.of(Endpoint.of(Plane.DATA, KafkaOptions.PROTOCOL, broker.getBootstrapServers())),
                Map.of());
    }

    private static ClusterConnection connect(BrokerDrivers drivers) {
        return drivers.connect(
                new ConnectRequest(KafkaDriver.SYSTEM, spec(), CredentialSource.none(), ConnectOptions.defaults()));
    }

    @Test
    void verifyAcceptsKafka28AndNamesTheTransactionListingItLacks() {
        try (BrokerDrivers drivers = BrokerDrivers.load();
                ClusterConnection connection = connect(drivers)) {
            assertThat(connection.nodes().describe(Scope.whole()).value().stream()
                            .map(node -> node.attributes()
                                    .raw("kafka.cluster_version")
                                    .orElseThrow())
                            .map(String::valueOf)
                            .toList())
                    .as("every broker reports the release the API keys named")
                    .isNotEmpty()
                    .containsOnly("at least 2.1");
            assertThat(connection
                            .access()
                            .probe()
                            .of(KafkaAccess.TRANSACTION_LISTING)
                            .status())
                    .isEqualTo(Assessment.Status.UNAVAILABLE);
            assertThat(connection
                            .access()
                            .probe()
                            .of(KafkaAccess.TRANSACTION_LISTING)
                            .reason())
                    .contains("Kafka 3.0 or later");
        }
    }

    @Test
    void theTransactionKindsAreNotListedAndReadingThemNamesWhy() {
        try (BrokerDrivers drivers = BrokerDrivers.load();
                ClusterConnection connection = connect(drivers)) {
            assertThat(connection.resources().kinds().stream().map(k -> k.id().value()))
                    .as("listing transactional ids and hanging transactions needs Kafka 3.0")
                    .contains("kafka.topic")
                    .doesNotContain(TRANSACTIONAL_ID.value(), HANGING_TRANSACTION.value());

            for (KindId kind : List.of(TRANSACTIONAL_ID, HANGING_TRANSACTION)) {
                assertThatThrownBy(() -> connection
                                .resources()
                                .read(ResourceQuery.of(kind))
                                .orThrow())
                        .as(kind.value())
                        .isInstanceOfSatisfying(BrokerException.class, e -> {
                            assertThat(e.status()).isEqualTo(Status.FAILED_PRECONDITION);
                            assertThat(e.reason()).isEqualTo(ErrorReasons.NOT_SUPPORTED);
                            assertThat(e.getMessage()).contains("Kafka 3.0 or later");
                        });
            }
        }
    }

    @Test
    void topicCreateDeleteAndPartitionIncrease() {
        try (BrokerDrivers drivers = BrokerDrivers.load();
                ClusterConnection connection = connect(drivers);
                Admin admin = Admin.create(Map.of("bootstrap.servers", broker.getBootstrapServers()))) {
            String name = Kafka.unique("zk28");
            ResourceId id = new ResourceId(KafkaKinds.TOPIC, ResourcePath.of(name));
            Attributes created = Attributes.builder()
                    .putRaw(KafkaKinds.PARTITIONS, 1L)
                    .putRaw(KafkaKinds.REPLICATION_FACTOR, 1L)
                    .build();

            connection
                    .operations()
                    .execute(id, new Operation.Create(created), Scope.whole())
                    .orThrow();
            assertThat(partitions(admin, name)).isEqualTo(1);

            connection
                    .operations()
                    .execute(
                            id,
                            new Operation.Update(Attributes.builder()
                                    .putRaw(KafkaKinds.PARTITIONS, 2L)
                                    .build()),
                            Scope.whole())
                    .orThrow();
            assertThat(Kafka.eventually(() -> partitions(admin, name), count -> count == 2))
                    .isEqualTo(2);

            connection
                    .operations()
                    .execute(id, Operation.delete(), Scope.whole())
                    .orThrow();
            assertThat(Kafka.eventually(() -> absent(admin, name), Boolean.TRUE::equals))
                    .isTrue();
        }
    }

    @Test
    void whatNeedsANewerKafkaIsDeclaredWithItsCauseAndTheReleaseThatHasIt() {
        try (BrokerDrivers drivers = BrokerDrivers.load();
                ClusterConnection connection = connect(drivers)) {
            var snapshot = connection.access().probe();

            for (var needs : Map.of(
                            KafkaAccess.PREFERRED_ELECTION, "Kafka 2.2",
                            KafkaAccess.BROKER_CONFIG_WRITE, "Kafka 2.3",
                            KafkaAccess.REASSIGNMENT, "Kafka 2.4",
                            KafkaAccess.GROUP_OFFSET_DELETE, "Kafka 2.4",
                            KafkaAccess.GROUP_MEMBER_REMOVAL, "Kafka 2.4",
                            ClientQuotas.CLIENT_QUOTAS, "Kafka 2.6",
                            KafkaAccess.TRANSACTION_LISTING, "Kafka 3.0")
                    .entrySet()) {
                Assessment assessment = snapshot.of(needs.getKey());
                assertThat(assessment.status()).as(needs.getKey().toString()).isEqualTo(Assessment.Status.UNAVAILABLE);
                assertThat(assessment.reason()).contains(needs.getValue());
                assertThat(assessment.cause()).contains(Assessment.Cause.VERSION);
            }
            assertThat(snapshot.of(KafkaAccess.QUORUM).cause()).contains(Assessment.Cause.MODE);
            assertThat(snapshot.of(KafkaAccess.ALTER_CLUSTER).status())
                    .as("Kafka 2.1 does not report rights, so none is called refused")
                    .isEqualTo(Assessment.Status.UNKNOWN);
            assertThat(snapshot.of(KafkaAccess.ALTER_CLUSTER).reason()).contains("Kafka 2.3 added it");
        }
    }

    @Test
    void aRequestThatNeedsANewerKafkaIsRefusedByNameAndNotSent() {
        try (BrokerDrivers drivers = BrokerDrivers.load();
                ClusterConnection connection = connect(drivers)) {
            assertThat(readOnly(connection, "1")).contains("log.dirs");

            assertThatThrownBy(() -> connection
                            .operations()
                            .execute(config("*"), update(SETTING, "2097152"), Scope.whole())
                            .orThrow())
                    .isInstanceOfSatisfying(BrokerException.class, e -> {
                        assertThat(e.status()).isEqualTo(Status.UNIMPLEMENTED);
                        assertThat(e.reason()).isEqualTo(ErrorReasons.UNSUPPORTED_VERSION);
                        assertThat(e.getMessage()).contains("Kafka 2.3 or later");
                    });
        }
    }

    private static int partitions(Admin admin, String name) {
        try {
            return admin.describeTopics(List.of(name))
                    .allTopicNames()
                    .get()
                    .get(name)
                    .partitions()
                    .size();
        } catch (Exception _) {
            return -1;
        }
    }

    private static boolean absent(Admin admin, String name) {
        try {
            return !admin.listTopics().names().get().contains(name);
        } catch (Exception _) {
            return false;
        }
    }

    private static ResourceId config(String name) {
        return new ResourceId(KafkaKinds.BROKER_CONFIG, ResourcePath.of(name));
    }

    private static Operation update(String key, String value) {
        return new Operation.Update(Attributes.builder().putRaw(key, value).build());
    }

    private static Resource listed(ClusterConnection connection, ResourceId id) {
        return connection.resources().read(ResourceQuery.of(KafkaKinds.BROKER_CONFIG)).orThrow().items().stream()
                .filter(resource -> resource.id().equals(id))
                .findFirst()
                .orElseThrow();
    }

    private static String readOnly(ClusterConnection connection, String broker) {
        return listed(connection, config(broker))
                .attributes()
                .raw(KafkaKinds.CONFIG_READ_ONLY)
                .map(String::valueOf)
                .orElse("");
    }
}
