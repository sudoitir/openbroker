package io.github.sudoitir.openbroker.kafka.admin;

import io.github.sudoitir.openbroker.BrokerException;
import io.github.sudoitir.openbroker.Deadline;
import io.github.sudoitir.openbroker.ErrorReasons;
import io.github.sudoitir.openbroker.Status;
import io.github.sudoitir.openbroker.access.Assessment;
import io.github.sudoitir.openbroker.access.Capability;
import io.github.sudoitir.openbroker.access.Remedy;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import org.apache.kafka.clients.admin.DescribeClusterOptions;
import org.apache.kafka.common.acl.AclOperation;

/**
 * What the account may do to the cluster as a whole, as the brokers themselves report it (KIP-430, Kafka 2.3). It is a
 * read: nothing is tried to find out. The rights on one topic or group are not covered.
 */
final class ClusterRights {

    /** One right on the cluster: what it is for, and its name as {@code kafka-acls.sh} takes it. */
    private record Right(Capability capability, AclOperation operation, String name, String use) {}

    private static final Right DESCRIBE = new Right(
            KafkaAccess.DESCRIBE_CLUSTER,
            AclOperation.DESCRIBE,
            "Describe",
            "read the access rules, the controller quorum and the log directories");

    private static final List<Right> OTHERS = List.of(
            new Right(
                    KafkaAccess.DESCRIBE_CLUSTER_CONFIGS,
                    AclOperation.DESCRIBE_CONFIGS,
                    "DescribeConfigs",
                    "read broker settings and client quotas"),
            new Right(
                    KafkaAccess.ALTER_CLUSTER_CONFIGS,
                    AclOperation.ALTER_CONFIGS,
                    "AlterConfigs",
                    "change broker settings and client quotas"),
            new Right(
                    KafkaAccess.ALTER_CLUSTER,
                    AclOperation.ALTER,
                    "Alter",
                    "reassign partitions, elect leaders or change access rules"));

    private static final Right CREATE =
            new Right(KafkaAccess.CREATE_ANY_TOPIC, AclOperation.CREATE, "Create", "create a topic of any name");

    private ClusterRights() {}

    static Map<Capability, Assessment> of(KafkaCluster cluster, Deadline deadline) {
        try {
            return assess(cluster.call(
                    "access.cluster-rights",
                    Optional.empty(),
                    deadline,
                    (admin, await) -> Optional.ofNullable(await.get(admin.describeCluster(new DescribeClusterOptions()
                                    .includeAuthorizedOperations(true)
                                    .timeoutMs(await.timeoutMs()))
                            .authorizedOperations()))));
        } catch (BrokerException e) {
            if (e.status() == Status.UNIMPLEMENTED || ErrorReasons.NOT_SUPPORTED.equals(e.reason())) {
                return assess(Optional.empty());
            }
            return all("The brokers did not say what the account may do: " + e.getMessage());
        }
    }

    /** {@code granted} is empty when the brokers do not report rights, and holds no right without Describe. */
    static Map<Capability, Assessment> assess(Optional<Set<AclOperation>> granted) {
        if (granted.isEmpty()) {
            return all("The brokers do not report what an account may do; Kafka 2.3 added it.");
        }
        Set<AclOperation> rights = granted.get();
        if (!rights.contains(AclOperation.DESCRIBE)) {
            Map<Capability, Assessment> out =
                    all("Kafka tells an account its rights only when it has Describe on the cluster.");
            out.put(DESCRIBE.capability(), refused(DESCRIBE));
            return out;
        }
        Map<Capability, Assessment> out = new LinkedHashMap<>();
        out.put(DESCRIBE.capability(), granted(DESCRIBE));
        for (Right right : OTHERS) {
            out.put(right.capability(), rights.contains(right.operation()) ? granted(right) : refused(right));
        }
        out.put(CREATE.capability(), rights.contains(CREATE.operation()) ? granted(CREATE) : perhapsByTopic());
        return out;
    }

    private static Map<Capability, Assessment> all(String unknown) {
        Map<Capability, Assessment> out = new LinkedHashMap<>();
        out.put(DESCRIBE.capability(), Assessment.unknown(unknown));
        OTHERS.forEach(right -> out.put(right.capability(), Assessment.unknown(unknown)));
        out.put(CREATE.capability(), Assessment.unknown(unknown));
        return out;
    }

    private static Assessment granted(Right right) {
        return Assessment.available("The account has " + right.name() + " on the cluster.");
    }

    private static Assessment refused(Right right) {
        return Assessment.unavailable("The account may not " + right.use() + ".", Optional.of(remedy(right)));
    }

    /** Kafka also creates a topic for an account with Create on its name, and these rights do not say. */
    private static Assessment perhapsByTopic() {
        return new Assessment(
                Assessment.Status.UNKNOWN,
                "The account does not have Create on the cluster; a rule on topic names may still let it create some.",
                Optional.of(remedy(CREATE)));
    }

    private static Remedy remedy(Right right) {
        return new Remedy(
                "Grant " + right.name() + " on the cluster.",
                "kafka-acls.sh --bootstrap-server <host:port> --add --allow-principal User:<account>" + " --operation "
                        + right.name() + " --cluster\n",
                "text/x-shellscript");
    }
}
