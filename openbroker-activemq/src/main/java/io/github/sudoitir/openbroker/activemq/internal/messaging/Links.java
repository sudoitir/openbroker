package io.github.sudoitir.openbroker.activemq.internal.messaging;

import io.github.sudoitir.openbroker.CallInfo;
import io.github.sudoitir.openbroker.Permit;
import io.github.sudoitir.openbroker.Plane;
import io.github.sudoitir.openbroker.activemq.internal.ClusterContext;
import io.github.sudoitir.openbroker.activemq.internal.NodeHandle;
import io.github.sudoitir.openbroker.activemq.internal.openwire.Endpoints;
import io.github.sudoitir.openbroker.messaging.LinkEvent;
import io.github.sudoitir.openbroker.messaging.LinkListener;
import io.github.sudoitir.openbroker.messaging.OperationInfo;
import io.github.sudoitir.openbroker.messaging.OperationType;
import io.github.sudoitir.openbroker.model.ResourceId;
import io.github.sudoitir.openbroker.support.messaging.EngineContext;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;

/** What the links of one connection's transport share: the connection, the listeners and the links to close. */
final class Links implements AutoCloseable {

    private static final System.Logger LOG = System.getLogger(Links.class.getName());
    private static final String SYSTEM = "activemq";

    private final ClusterContext cluster;
    private final EngineContext engine;
    private final CopyOnWriteArrayList<LinkListener> listeners = new CopyOnWriteArrayList<>();
    private final Set<AutoCloseable> open = ConcurrentHashMap.newKeySet();

    Links(ClusterContext cluster) {
        this.cluster = cluster;
        this.engine = EngineContext.of(cluster.options());
        if (cluster.options().observer() instanceof LinkListener observer) {
            listeners.add(observer);
        }
    }

    ClusterContext cluster() {
        return cluster;
    }

    EngineContext engine() {
        return engine;
    }

    /** Hears the state changes of every link until the result is closed. */
    AutoCloseable watch(LinkListener listener) {
        listeners.add(listener);
        return () -> listeners.remove(listener);
    }

    /** Passes one link's event to everyone who watches. */
    void fire(LinkEvent event) {
        for (LinkListener listener : listeners) {
            try {
                listener.changed(event);
            } catch (RuntimeException e) {
                LOG.log(System.Logger.Level.WARNING, "A link listener failed", e);
            }
        }
    }

    /** Remembers a link so that closing the connection closes it. */
    <T extends AutoCloseable> T track(T link) {
        open.add(link);
        return link;
    }

    void forget(AutoCloseable link) {
        open.remove(link);
    }

    /** Asks the caller's interceptor to admit a control call: an open or a commit. */
    Permit admit(NodeHandle node, String operation, Optional<ResourceId> target) {
        return cluster.options()
                .interceptor()
                .admit(new CallInfo(node.id(), node.openwire(), Plane.DATA, operation, 1, target));
    }

    /** The telemetry description of one operation on a destination. */
    OperationInfo info(
            OperationType type, ResourceId destination, Optional<ResourceId> subscription, NodeHandle node, int count) {
        Optional<String> host = Optional.empty();
        OptionalInt port = OptionalInt.empty();
        try {
            Endpoints.Endpoint endpoint = Endpoints.parse(node.openwire());
            host = Optional.of(endpoint.host());
            port = OptionalInt.of(endpoint.port());
        } catch (RuntimeException e) {
            // an address the driver does not read is reported without host and port
        }
        return new OperationInfo(
                SYSTEM,
                type,
                type.name().toLowerCase(Locale.ROOT),
                destination,
                subscription,
                node.id(),
                host,
                port,
                count);
    }

    @Override
    public void close() {
        List<AutoCloseable> all = new ArrayList<>(open);
        for (AutoCloseable link : all) {
            try {
                link.close();
            } catch (Exception e) {
                LOG.log(System.Logger.Level.DEBUG, "A link failed to close", e);
            }
        }
        open.clear();
    }
}
