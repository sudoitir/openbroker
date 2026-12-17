/**
 * Client quotas of one Kafka cluster: who is throttled, to what, and what a change would do to everyone it reaches.
 *
 * <p>This is native Kafka behaviour, so it is reached through {@code ClusterConnection.unwrap(ClientQuotas.class)}
 * rather than being part of the neutral facets every driver must offer.
 */
@NullMarked
package io.github.sudoitir.openbroker.kafka.quota;

import org.jspecify.annotations.NullMarked;
