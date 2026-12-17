/**
 * The Kafka Connect cluster one Kafka cluster is configured with: connectors, their tasks and their settings, and
 * previewed changes to them.
 *
 * <p>This is native Kafka behaviour reached through {@code ClusterConnection.unwrap(ConnectCatalog.class)}. The
 * facet speaks Connect's REST interface at {@code connect.url}. A connector's secrets are masked inside this
 * package on every path a value leaves it by, because Connect itself returns them in clear.
 */
@NullMarked
package io.github.sudoitir.openbroker.kafka.connect;

import org.jspecify.annotations.NullMarked;
