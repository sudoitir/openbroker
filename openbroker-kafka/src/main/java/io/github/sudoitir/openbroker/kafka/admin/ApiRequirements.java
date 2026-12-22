package io.github.sudoitir.openbroker.kafka.admin;

import io.github.sudoitir.openbroker.access.Assessment;
import io.github.sudoitir.openbroker.access.Capability;
import io.github.sudoitir.openbroker.access.Remedy;
import io.github.sudoitir.openbroker.kafka.quota.ClientQuotas;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * What each version-dependent capability needs from the brokers: the API keys and the versions of them every broker
 * must serve. Presence is read from the table the brokers answer, never from a release label and never by a trial
 * write (ADR-0051). Each row is a protocol fact, checked against Kafka's source at the release that introduced it.
 */
final class ApiRequirements {

    /** One API key at a version. */
    record Api(int key, int version, String name) {}

    /** What a capability needs, and the release that first has it. */
    record Requirement(Capability capability, String what, String since, List<Api> apis) {

        Assessment assess(ClusterApis table) {
            if (!table.any()) {
                return Assessment.unknown(
                        "No broker answered with the API versions it serves, so " + what + " was not assessed.");
            }
            for (Api api : apis) {
                if (!table.keys().serves(api.key, api.version)) {
                    int newest = table.keys().newest(api.key);
                    String found = newest < 0
                            ? (table.complete() ? "no broker serves " : "a broker does not serve ") + api.name
                            : (table.complete() ? "the brokers serve " : "a broker serves ") + api.name
                                    + " only up to version " + newest;
                    return Assessment.unavailable(
                            capitalise(what) + " needs Kafka " + since + " or later: " + found + ".",
                            Assessment.Cause.VERSION,
                            Optional.of(new Remedy(
                                    "Upgrade every broker to Kafka " + since + " or later.", "", "text/plain")));
                }
            }
            if (!table.complete()) {
                return Assessment.unknown(capitalise(what) + " is served by the " + table.reached()
                        + " broker(s) that answered, but " + (table.silent() + (table.truncated() ? 1 : 0))
                        + " did not or were not asked, so it is not known for the whole cluster.");
            }
            return Assessment.available("Every broker serves " + what + ".");
        }

        private static String capitalise(String text) {
            return Character.toUpperCase(text.charAt(0)) + text.substring(1);
        }
    }

    /** The API keys of Kafka's protocol this driver's capabilities depend on. */
    static final int ELECT_LEADERS = 43;

    static final int INCREMENTAL_ALTER_CONFIGS = 44;
    static final int ALTER_PARTITION_REASSIGNMENTS = 45;
    static final int LIST_PARTITION_REASSIGNMENTS = 46;
    static final int OFFSET_DELETE = 47;
    static final int DESCRIBE_CLIENT_QUOTAS = 48;
    static final int ALTER_CLIENT_QUOTAS = 49;
    static final int LEAVE_GROUP = 13;
    static final int TXN_OFFSET_COMMIT = 28;

    /** {@code CreateTopics}, and its version 4, which takes a topic without its partition count and replication factor (KIP-464, 2.4). */
    static final int CREATE_TOPICS = 19;

    static final int CREATE_TOPICS_DEFAULTS = 4;
    /** {@code OffsetFetch} and {@code FindCoordinator}, and the versions that take many groups in one request (KIP-709 and KIP-699, 3.0). */
    static final int OFFSET_FETCH = 9;

    static final int OFFSET_FETCH_BATCHED = 8;
    static final int FIND_COORDINATOR = 10;
    static final int FIND_COORDINATOR_BATCHED = 4;
    static final int PRODUCE = 0;
    static final int FETCH = 1;

    /** Produce version 7 and Fetch version 10 are the newest of Kafka 2.1, the oldest broker a 4.x client reaches (KIP-896). */
    static final int FLOOR_PRODUCE = 7;

    static final int FLOOR_FETCH = 10;

    /** Client quotas: describe and alter both. */
    static final Requirement CLIENT_QUOTAS = new Requirement(
            ClientQuotas.CLIENT_QUOTAS,
            "describing and altering client quotas",
            "2.6",
            List.of(
                    new Api(DESCRIBE_CLIENT_QUOTAS, 0, "DescribeClientQuotas"),
                    new Api(ALTER_CLIENT_QUOTAS, 0, "AlterClientQuotas")));

    /** The capabilities whose presence the API table decides, in the order they are reported. */
    static final List<Requirement> ALL = List.of(
            new Requirement(
                    KafkaAccess.PREFERRED_ELECTION,
                    "preferred leader election",
                    "2.2",
                    List.of(new Api(ELECT_LEADERS, 0, "ElectLeaders"))),
            new Requirement(
                    KafkaAccess.BROKER_CONFIG_WRITE,
                    "changing a dynamic broker setting",
                    "2.3",
                    List.of(new Api(INCREMENTAL_ALTER_CONFIGS, 0, "IncrementalAlterConfigs"))),
            new Requirement(
                    KafkaAccess.REASSIGNMENT,
                    "partition reassignment",
                    "2.4",
                    List.of(
                            new Api(ALTER_PARTITION_REASSIGNMENTS, 0, "AlterPartitionReassignments"),
                            new Api(LIST_PARTITION_REASSIGNMENTS, 0, "ListPartitionReassignments"))),
            new Requirement(
                    KafkaAccess.GROUP_OFFSET_DELETE,
                    "deleting a group's offsets for a topic",
                    "2.4",
                    List.of(new Api(OFFSET_DELETE, 0, "OffsetDelete"))),
            new Requirement(
                    KafkaAccess.GROUP_MEMBER_REMOVAL,
                    "removing members from a group",
                    "2.4",
                    List.of(new Api(LEAVE_GROUP, 3, "LeaveGroup"))),
            new Requirement(
                    KafkaAccess.TRANSACTED_OFFSETS,
                    "committing consumed offsets inside a transaction",
                    "2.5",
                    List.of(new Api(TXN_OFFSET_COMMIT, 3, "TxnOffsetCommit"))),
            CLIENT_QUOTAS);

    private ApiRequirements() {}

    /** The assessment of every capability in {@link #ALL}. */
    static Map<Capability, Assessment> assess(ClusterApis table) {
        Map<Capability, Assessment> out = new LinkedHashMap<>();
        for (Requirement requirement : ALL) {
            out.put(requirement.capability(), requirement.assess(table));
        }
        return out;
    }

    /** Whether the brokers' newest Produce and Fetch versions reach the oldest Kafka this driver supports. */
    static boolean atFloor(ApiVersions.Keys keys) {
        return keys.serves(PRODUCE, FLOOR_PRODUCE) && keys.serves(FETCH, FLOOR_FETCH);
    }
}
