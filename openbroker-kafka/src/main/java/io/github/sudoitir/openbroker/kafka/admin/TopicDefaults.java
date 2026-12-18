package io.github.sudoitir.openbroker.kafka.admin;

import io.github.sudoitir.openbroker.ErrorReasons;
import io.github.sudoitir.openbroker.Status;
import io.github.sudoitir.openbroker.support.Deadlines;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.Config;
import org.apache.kafka.clients.admin.ConfigEntry;
import org.apache.kafka.clients.admin.DescribeClusterOptions;
import org.apache.kafka.clients.admin.DescribeConfigsOptions;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.config.ConfigResource;

/**
 * A new topic that names neither its partition count nor its replication factor takes the broker's own defaults. Kafka
 * before 2.4 cannot be told to use them (CreateTopics version 4, KIP-464), so there the same two settings are read from
 * a broker and sent (ADR-0051).
 */
public final class TopicDefaults {

    private TopicDefaults() {}

    /** A {@link NewTopic}, with the broker's defaults filled in where the brokers cannot apply them themselves. */
    public static NewTopic newTopic(
            KafkaCluster cluster,
            Admin admin,
            Await await,
            String name,
            Optional<Integer> partitions,
            Optional<Short> replication) {
        if ((partitions.isEmpty() || replication.isEmpty()) && !brokersApplyDefaults(cluster, admin, await)) {
            Map<String, String> defaults = brokerDefaults(admin, await);
            partitions = partitions.or(() -> Optional.of(number(defaults, "num.partitions")));
            replication = replication.or(() -> Optional.of((short) number(defaults, "default.replication.factor")));
        }
        return new NewTopic(name, partitions, replication);
    }

    /** Whether the brokers take a topic without its sizes (CreateTopics version 4, Kafka 2.4). */
    private static boolean brokersApplyDefaults(KafkaCluster cluster, Admin admin, Await await) {
        ClusterApis table = cluster.apis(admin, await, Deadlines.current(cluster.options()));
        // A table nobody answered says nothing: the call is sent as before and the broker settles it.
        return !table.any()
                || table.keys().serves(ApiRequirements.CREATE_TOPICS, ApiRequirements.CREATE_TOPICS_DEFAULTS);
    }

    /** The partition count and replication factor a broker applies to a topic that names neither. */
    private static Map<String, String> brokerDefaults(Admin admin, Await await) {
        Node broker =
                await
                        .get(admin.describeCluster(new DescribeClusterOptions().timeoutMs(await.timeoutMs()))
                                .nodes())
                        .stream()
                        .findFirst()
                        .orElseThrow(() -> KafkaErrors.refused(
                                Status.UNAVAILABLE,
                                ErrorReasons.UNREACHABLE,
                                "The cluster named no broker to read defaults from."));
        ConfigResource resource = new ConfigResource(ConfigResource.Type.BROKER, broker.idString());
        Config config = await.get(admin.describeConfigs(
                                List.of(resource), new DescribeConfigsOptions().timeoutMs(await.timeoutMs()))
                        .all())
                .get(resource);
        Map<String, String> out = new LinkedHashMap<>();
        for (String setting : List.of("num.partitions", "default.replication.factor")) {
            ConfigEntry entry = config == null ? null : config.get(setting);
            if (entry != null && entry.value() != null) {
                out.put(setting, entry.value());
            }
        }
        return out;
    }

    private static int number(Map<String, String> defaults, String setting) {
        try {
            return Integer.parseInt(Objects.requireNonNull(defaults.get(setting)));
        } catch (RuntimeException e) {
            throw KafkaErrors.refused(
                    Status.FAILED_PRECONDITION,
                    ErrorReasons.PRECONDITION_FAILED,
                    "This broker is before Kafka 2.4 and cannot apply its own " + setting
                            + " to a new topic, and the setting could not be read: name it in the request.");
        }
    }
}
