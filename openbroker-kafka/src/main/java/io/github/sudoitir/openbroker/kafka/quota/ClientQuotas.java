package io.github.sudoitir.openbroker.kafka.quota;

import io.github.sudoitir.openbroker.BrokerException;
import io.github.sudoitir.openbroker.access.Assessment;
import io.github.sudoitir.openbroker.access.Capability;
import io.github.sudoitir.openbroker.operation.Precondition;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * The client quotas of one Kafka cluster, reached through {@code ClusterConnection.unwrap(ClientQuotas.class)}
 * because a quota set by user and client id is not a resource every driver has.
 *
 * <p>A change is previewed first: a preview writes nothing, asks the cluster to validate the change, and carries an
 * etag over every quota on the cluster (an effective limit depends on every row). Passing that etag to
 * {@link #apply} through {@link Precondition#ifMatch} runs the change only on what was previewed; a stale etag is
 * refused with {@code FAILED_PRECONDITION}/{@code PRECONDITION_FAILED} and writes nothing.
 */
public interface ClientQuotas {

    /** The cluster serves the quota APIs and the account may read quotas. */
    Capability CLIENT_QUOTAS = new Capability("kafka.client-quotas");

    /** Whether the cluster can describe and alter quotas, and why not. Unknown is not unavailable. */
    Assessment capability();

    /** The quotas matching {@code filter}, in entity order. */
    List<ClientQuota> list(QuotaFilter filter);

    /**
     * What setting and removing limits for {@code entity} would do. An empty value in {@code change} removes the limit.
     *
     * @throws BrokerException with {@code INVALID_ARGUMENT} when {@code change} is empty
     */
    QuotaPreview preview(QuotaEntity entity, Map<String, Optional<Double>> change);

    /**
     * Makes the change and returns the limits of {@code entity} read back.
     *
     * @throws BrokerException with {@code FAILED_PRECONDITION} when {@code condition} no longer matches
     */
    ClientQuota apply(QuotaEntity entity, Map<String, Optional<Double>> change, Precondition condition);
}
