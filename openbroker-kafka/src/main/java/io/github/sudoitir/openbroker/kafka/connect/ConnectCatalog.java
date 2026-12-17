package io.github.sudoitir.openbroker.kafka.connect;

import io.github.sudoitir.openbroker.BrokerException;
import io.github.sudoitir.openbroker.access.Assessment;
import io.github.sudoitir.openbroker.access.Capability;
import io.github.sudoitir.openbroker.operation.Precondition;
import java.util.List;
import java.util.Map;

/**
 * The Kafka Connect cluster this Kafka cluster is configured with ({@code connect.url}), reached through
 * {@code ClusterConnection.unwrap(ConnectCatalog.class)}.
 *
 * <p>Every change is previewed first. A preview writes nothing and carries an etag over the connector's state;
 * passing it to the change through {@link Precondition#ifMatch} runs the change only on what was previewed, and a stale
 * one is refused with {@code FAILED_PRECONDITION}/{@code PRECONDITION_FAILED}. The etag leaves out secret values, so a
 * secret that is rotated elsewhere does not invalidate a preview.
 *
 * <p>Connect returns a connector's secrets in clear. This facet masks them on every read, so no secret leaves it.
 * A failure carries Connect's status as the SDK's: not found, already exists, invalid, unauthenticated, denied,
 * unavailable (a rebalance is unavailable and retryable), and in doubt for a write that may have been applied.
 */
public interface ConnectCatalog {

    /** The Connect cluster is configured, reachable and serves this Kafka cluster. */
    Capability CONNECT = new Capability("kafka.connect");

    /**
     * Whether a Connect URL is set, answers, and belongs to this Kafka cluster (its {@code kafka_cluster_id} is the
     * cluster's own). Unknown, not unavailable, when it cannot be reached.
     */
    Assessment capability();

    /** The connectors, failed first and then by name, at most {@code limit}. */
    Connectors connectors(int limit);

    /**
     * One connector with its tasks, settings and topics.
     *
     * @throws BrokerException with {@code NOT_FOUND} when there is no such connector
     */
    Connector connector(String name);

    /** The connector classes the cluster has installed. */
    List<ConnectorPlugin> plugins();

    /** What creating {@code name} with {@code config} would do. */
    ConnectorPreview previewCreate(String name, Map<String, String> config);

    /**
     * Creates a connector. It never replaces one.
     *
     * @throws BrokerException with {@code ALREADY_EXISTS} when the name is taken
     */
    Connector create(String name, Map<String, String> config, Precondition condition);

    /** What changing {@code name}'s settings by {@code edit} would do. */
    ConnectorPreview previewUpdate(String name, ConfigEdit edit);

    /** Changes the settings of {@code name}: the current ones with {@code edit} applied. */
    Connector update(String name, ConfigEdit edit, Precondition condition);

    /** What deleting {@code name} would do. */
    ConnectorPreview previewDelete(String name);

    void delete(String name, Precondition condition);

    /** What pausing, resuming or restarting {@code name} would do. */
    ConnectorPreview previewControl(String name, ConnectorControl control);

    /** Pauses, resumes or restarts {@code name} and returns it as it then reads. */
    Connector control(String name, ConnectorControl control, Precondition condition);
}
