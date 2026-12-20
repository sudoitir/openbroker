package io.github.sudoitir.openbroker.activemq.internal.admin;

import io.github.sudoitir.openbroker.BrokerSystem;
import io.github.sudoitir.openbroker.ClusterConnection;
import io.github.sudoitir.openbroker.ClusterSpec;
import io.github.sudoitir.openbroker.ConnectionReport;
import io.github.sudoitir.openbroker.Partial;
import io.github.sudoitir.openbroker.access.Access;
import io.github.sudoitir.openbroker.activemq.ActiveMqManagement;
import io.github.sudoitir.openbroker.activemq.internal.ClusterContext;
import io.github.sudoitir.openbroker.activemq.internal.MessagingPlane;
import io.github.sudoitir.openbroker.activemq.internal.QueueAdmin;
import io.github.sudoitir.openbroker.activemq.internal.jolokia.NodeJolokia;
import io.github.sudoitir.openbroker.messaging.Messages;
import io.github.sudoitir.openbroker.messaging.Transport;
import io.github.sudoitir.openbroker.model.NodeDescription;
import io.github.sudoitir.openbroker.model.Nodes;
import io.github.sudoitir.openbroker.model.Resources;
import io.github.sudoitir.openbroker.model.Scope;
import io.github.sudoitir.openbroker.notification.Notifications;
import io.github.sudoitir.openbroker.operation.Operations;
import io.github.sudoitir.openbroker.support.Deadlines;
import java.util.List;
import java.util.Optional;
import java.util.function.Function;

/** One connection to an ActiveMQ Classic broker, or to a network of them. Thread-safe. */
public final class ActiveMqConnection implements ClusterConnection {

    private final BrokerSystem system;
    private final Cluster cluster;
    private final ActiveMqNodes nodes;
    private final ActiveMqResources resources;
    private final ActiveMqOperations operations;
    private final ActiveMqNotifications notifications;
    private final MessagingPlane messaging;
    private final ActiveMqAccess access;

    public ActiveMqConnection(
            BrokerSystem system, ClusterContext context, Function<QueueAdmin, MessagingPlane> messaging) {
        this.system = system;
        this.cluster = new Cluster(context);
        this.nodes = new ActiveMqNodes(cluster);
        this.resources = new ActiveMqResources(cluster);
        this.operations = new ActiveMqOperations(cluster);
        this.notifications = new ActiveMqNotifications(cluster, resources);
        this.messaging = messaging.apply(new ActiveMqAdmin(cluster));
        this.access = new ActiveMqAccess(cluster, this.messaging);
    }

    /** Reads every node and probes what the accounts can do; fails when two nodes serve at once. */
    public ConnectionReport verify() {
        Partial<List<NodeDescription>> described = nodes.describe(Scope.whole());
        return new ConnectionReport(described, access.probe());
    }

    @Override
    public BrokerSystem system() {
        return system;
    }

    @Override
    public Nodes nodes() {
        return nodes;
    }

    @Override
    public Resources resources() {
        return resources;
    }

    @Override
    public Operations operations() {
        return operations;
    }

    @Override
    public Messages messages() {
        return messaging.messages();
    }

    @Override
    public Access access() {
        return access;
    }

    @Override
    public Optional<Notifications> notifications() {
        return Optional.of(notifications);
    }

    @Override
    public Optional<Transport> transport() {
        return Optional.of(messaging.transport());
    }

    @Override
    public void reconfigure(ClusterSpec spec) {
        cluster.context().reconfigure(spec);
    }

    @Override
    public <T> Optional<T> unwrap(Class<T> type) {
        if (type == ActiveMqManagement.class) {
            ActiveMqManagement management = node -> new NodeJolokia(
                    cluster.jolokia(cluster.context().node(node)), () -> Deadlines.current(cluster.options()));
            return Optional.of(type.cast(management));
        }
        return Optional.empty();
    }

    @Override
    public void close() {
        notifications.closeAll();
        messaging.close();
    }

    /** Management as the messaging plane sees it, until the Jolokia client answers for it. */
}
