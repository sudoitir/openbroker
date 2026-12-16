package io.github.sudoitir.openbroker.activemq.internal;

import io.github.sudoitir.openbroker.Endpoint;
import io.github.sudoitir.openbroker.NodeId;
import io.github.sudoitir.openbroker.NodeSpec;
import io.github.sudoitir.openbroker.Plane;
import io.github.sudoitir.openbroker.activemq.ActiveMqOptions;
import java.net.URI;
import java.util.Objects;
import java.util.Optional;

/**
 * One declared node of the shared-store group, as the caller gave it: its Jolokia agent, when declared, and its
 * OpenWire address ({@code tcp://host:port} or {@code ssl://host:port}), which every node has.
 */
public record NodeHandle(NodeId id, Optional<URI> jolokia, String openwire) {

    public NodeHandle {
        Objects.requireNonNull(id, "id");
        Objects.requireNonNull(jolokia, "jolokia");
        Objects.requireNonNull(openwire, "openwire");
    }

    /** The node {@code spec} declares; its shape was checked by the driver. */
    public static NodeHandle of(NodeSpec spec) {
        return new NodeHandle(
                spec.id(),
                spec.endpoint(Plane.MANAGEMENT, ActiveMqOptions.JOLOKIA).map(e -> URI.create(e.address())),
                spec.endpoint(Plane.DATA, ActiveMqOptions.OPENWIRE)
                        .map(Endpoint::address)
                        .orElseThrow(() -> Refusals.invalid("Node " + spec.id() + " has no openwire endpoint.")));
    }
}
