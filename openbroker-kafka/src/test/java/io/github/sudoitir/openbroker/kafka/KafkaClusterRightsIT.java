package io.github.sudoitir.openbroker.kafka;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.sudoitir.openbroker.BrokerDrivers;
import io.github.sudoitir.openbroker.ClusterConnection;
import io.github.sudoitir.openbroker.ClusterSpec;
import io.github.sudoitir.openbroker.ConnectOptions;
import io.github.sudoitir.openbroker.ConnectRequest;
import io.github.sudoitir.openbroker.CredentialSource;
import io.github.sudoitir.openbroker.Credentials;
import io.github.sudoitir.openbroker.Endpoint;
import io.github.sudoitir.openbroker.NodeId;
import io.github.sudoitir.openbroker.NodeSpec;
import io.github.sudoitir.openbroker.Plane;
import io.github.sudoitir.openbroker.access.AccessSnapshot;
import io.github.sudoitir.openbroker.access.Assessment.Status;
import io.github.sudoitir.openbroker.access.Capability;
import io.github.sudoitir.openbroker.kafka.admin.KafkaAccess;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.common.acl.AccessControlEntry;
import org.apache.kafka.common.acl.AclBinding;
import org.apache.kafka.common.acl.AclOperation;
import org.apache.kafka.common.acl.AclPermissionType;
import org.apache.kafka.common.resource.PatternType;
import org.apache.kafka.common.resource.Resource;
import org.apache.kafka.common.resource.ResourcePattern;
import org.apache.kafka.common.resource.ResourceType;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.testcontainers.kafka.KafkaContainer;

/** What three accounts may do to a cluster that authorizes, as its brokers report it. */
class KafkaClusterRightsIT {

    private static final String ROOT = "root";
    private static final String READER = "reader";
    private static final String STRANGER = "stranger";
    private static final String PASSWORD = UUID.randomUUID().toString();

    private static final List<Capability> RIGHTS = List.of(
            KafkaAccess.DESCRIBE_CLUSTER,
            KafkaAccess.DESCRIBE_CLUSTER_CONFIGS,
            KafkaAccess.ALTER_CLUSTER_CONFIGS,
            KafkaAccess.ALTER_CLUSTER,
            KafkaAccess.CREATE_ANY_TOPIC);

    private static KafkaContainer broker;

    @BeforeAll
    static void start() throws Exception {
        broker = KafkaTestCluster.kraftBroker(KafkaTestCluster.kraftImage())
                .withEnv(
                        "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP",
                        "BROKER:PLAINTEXT,PLAINTEXT:SASL_PLAINTEXT,CONTROLLER:PLAINTEXT")
                .withEnv("KAFKA_SASL_ENABLED_MECHANISMS", "PLAIN")
                .withEnv(
                        "KAFKA_LISTENER_NAME_PLAINTEXT_PLAIN_SASL_JAAS_CONFIG",
                        jaas("user_" + ROOT, "user_" + READER, "user_" + STRANGER))
                .withEnv("KAFKA_AUTHORIZER_CLASS_NAME", "org.apache.kafka.metadata.authorizer.StandardAuthorizer")
                .withEnv("KAFKA_SUPER_USERS", "User:ANONYMOUS;User:" + ROOT)
                .withEnv("KAFKA_HEAP_OPTS", "-Xms128m -Xmx384m");
        broker.start();
        try (Admin admin = Admin.create(Map.of(
                "bootstrap.servers",
                broker.getBootstrapServers(),
                "security.protocol",
                "SASL_PLAINTEXT",
                "sasl.mechanism",
                "PLAIN",
                "sasl.jaas.config",
                "org.apache.kafka.common.security.plain.PlainLoginModule required username=\"" + ROOT + "\" password=\""
                        + PASSWORD + "\";"))) {
            admin.createAcls(List.of(
                            allow(AclOperation.DESCRIBE),
                            allow(AclOperation.DESCRIBE_CONFIGS),
                            new AclBinding(
                                    new ResourcePattern(ResourceType.TOPIC, "*", PatternType.LITERAL),
                                    allow(AclOperation.CREATE).entry())))
                    .all()
                    .get();
        }
    }

    @AfterAll
    static void stop() {
        broker.stop();
    }

    @Test
    void anAccountThatMayDoEverythingHasEveryRight() {
        AccessSnapshot access = accessOf(ROOT);

        assertThat(RIGHTS).allMatch(right -> access.of(right).status() == Status.AVAILABLE);
    }

    @Test
    void anAccountThatMayOnlyReadLacksTheRightsToChangeAndIsToldHowToGetThem() {
        AccessSnapshot access = accessOf(READER);

        assertThat(access.of(KafkaAccess.DESCRIBE_CLUSTER).status()).isEqualTo(Status.AVAILABLE);
        assertThat(access.of(KafkaAccess.DESCRIBE_CLUSTER_CONFIGS).status()).isEqualTo(Status.AVAILABLE);
        for (Capability change : List.of(KafkaAccess.ALTER_CLUSTER_CONFIGS, KafkaAccess.ALTER_CLUSTER)) {
            assertThat(access.of(change).status()).as(change.id()).isEqualTo(Status.UNAVAILABLE);
            assertThat(access.of(change).remedy().orElseThrow().snippet()).contains("--cluster");
        }
    }

    @Test
    void anAccountThatMayCreateTopicsByNameIsNotCalledUnable() {
        assertThat(accessOf(READER).of(KafkaAccess.CREATE_ANY_TOPIC).status()).isEqualTo(Status.UNKNOWN);
    }

    @Test
    void anAccountWithoutDescribeIsToldThatAloneAndTheRestIsUnknown() {
        AccessSnapshot access = accessOf(STRANGER);

        assertThat(access.of(KafkaAccess.DESCRIBE_CLUSTER).status()).isEqualTo(Status.UNAVAILABLE);
        assertThat(RIGHTS.subList(1, RIGHTS.size()))
                .allMatch(right -> access.of(right).status() == Status.UNKNOWN);
    }

    private static AccessSnapshot accessOf(String user) {
        ClusterSpec spec = new ClusterSpec(
                List.of(new NodeSpec(
                        NodeId.of("1"),
                        List.of(Endpoint.of(Plane.DATA, KafkaOptions.PROTOCOL, broker.getBootstrapServers())))),
                List.of(),
                Map.of(
                        KafkaOptions.SECURITY_PROTOCOL, KafkaOptions.SASL_PLAINTEXT,
                        KafkaOptions.SASL_MECHANISM, KafkaOptions.PLAIN));
        try (BrokerDrivers drivers = BrokerDrivers.load();
                ClusterConnection connection = drivers.connect(new ConnectRequest(
                        KafkaDriver.SYSTEM,
                        spec,
                        CredentialSource.of(Credentials.usernamePassword(user, PASSWORD)),
                        ConnectOptions.defaults()))) {
            return connection.access().probe();
        }
    }

    private static String jaas(String... users) {
        StringBuilder out = new StringBuilder("org.apache.kafka.common.security.plain.PlainLoginModule required");
        for (String user : users) {
            out.append(' ').append(user).append("=\"").append(PASSWORD).append('"');
        }
        return out.append(';').toString();
    }

    private static AclBinding allow(AclOperation operation) {
        return new AclBinding(
                new ResourcePattern(ResourceType.CLUSTER, Resource.CLUSTER_NAME, PatternType.LITERAL),
                new AccessControlEntry("User:" + READER, "*", operation, AclPermissionType.ALLOW));
    }
}
