package io.github.sudoitir.openbroker.activemq;

import io.github.sudoitir.openbroker.Incubating;
import io.github.sudoitir.openbroker.NodeId;

/**
 * What only ActiveMQ Classic can do, reached through {@code ClusterConnection#unwrap(ActiveMqManagement.class)}:
 * the management operations that have no neutral meaning. Code that uses it is ActiveMQ-specific by
 * definition; keep it in one place.
 */
@Incubating
public interface ActiveMqManagement {

    /** The node's Jolokia agent. */
    ActiveMqJolokia jolokia(NodeId node);
}
