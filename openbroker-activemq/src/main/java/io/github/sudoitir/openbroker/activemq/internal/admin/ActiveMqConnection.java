package io.github.sudoitir.openbroker.activemq.internal.admin;

import io.github.sudoitir.openbroker.BrokerSystem;
import io.github.sudoitir.openbroker.ClusterConnection;
import io.github.sudoitir.openbroker.ClusterSpec;
import io.github.sudoitir.openbroker.ConnectionReport;
import io.github.sudoitir.openbroker.access.Access;
import io.github.sudoitir.openbroker.access.Assessment;
import io.github.sudoitir.openbroker.activemq.internal.ClusterContext;
import io.github.sudoitir.openbroker.activemq.internal.MessagingPlane;
import io.github.sudoitir.openbroker.activemq.internal.QueueAdmin;
import io.github.sudoitir.openbroker.activemq.internal.Unimplemented;
import io.github.sudoitir.openbroker.messaging.BulkOutcome;
import io.github.sudoitir.openbroker.messaging.MessageAction;
import io.github.sudoitir.openbroker.messaging.MessageRef;
import io.github.sudoitir.openbroker.messaging.Messages;
import io.github.sudoitir.openbroker.messaging.Transport;
import io.github.sudoitir.openbroker.model.Nodes;
import io.github.sudoitir.openbroker.model.ResourceId;
import io.github.sudoitir.openbroker.model.Resources;
import io.github.sudoitir.openbroker.notification.Notifications;
import io.github.sudoitir.openbroker.operation.Operations;
import java.util.List;
import java.util.Optional;
import java.util.function.Function;

/** One connection to an ActiveMQ Classic shared-store group. Thread-safe. */
public final class ActiveMqConnection implements ClusterConnection {

    private final BrokerSystem system;
    private final ClusterContext cluster;
    private final MessagingPlane messaging;

    /**
     * @param messaging builds the messaging plane from the management this connection offers it
     */
    public ActiveMqConnection(
            BrokerSystem system, ClusterContext cluster, Function<QueueAdmin, MessagingPlane> messaging) {
        this.system = system;
        this.cluster = cluster;
        this.messaging = messaging.apply(new PendingAdmin());
    }

    /** The nodes and the access of the group, for {@code BrokerDriver.verify}. */
    public ConnectionReport verify() {
        throw Unimplemented.notYet("verify a connection");
    }

    @Override
    public BrokerSystem system() {
        return system;
    }

    @Override
    public Nodes nodes() {
        throw Unimplemented.notYet("describe nodes");
    }

    @Override
    public Resources resources() {
        throw Unimplemented.notYet("list resources");
    }

    @Override
    public Operations operations() {
        throw Unimplemented.notYet("run operations");
    }

    @Override
    public Messages messages() {
        return messaging.messages();
    }

    @Override
    public Access access() {
        throw Unimplemented.notYet("assess access");
    }

    @Override
    public Optional<Notifications> notifications() {
        return Optional.empty();
    }

    @Override
    public Optional<Transport> transport() {
        return Optional.of(messaging.transport());
    }

    @Override
    public void reconfigure(ClusterSpec spec) {
        cluster.reconfigure(spec);
    }

    @Override
    public <T> Optional<T> unwrap(Class<T> type) {
        return Optional.empty();
    }

    @Override
    public void close() {
        messaging.close();
    }

    /** Management as the messaging plane sees it, until the Jolokia client answers for it. */
    private static final class PendingAdmin implements QueueAdmin {

        @Override
        public long queueSize(ResourceId queue) {
            throw Unimplemented.notYet("read queue sizes");
        }

        @Override
        public boolean isDeadLetterQueue(ResourceId queue) {
            throw Unimplemented.notYet("read dead-letter queues");
        }

        @Override
        public BulkOutcome actOnIds(ResourceId queue, List<MessageRef> refs, MessageAction action) {
            throw Unimplemented.notYet("act on messages by id");
        }

        @Override
        public BulkOutcome actOnMatching(ResourceId queue, Optional<String> selector, MessageAction action) {
            throw Unimplemented.notYet("act on matching messages");
        }

        @Override
        public Assessment management() {
            return Assessment.unknown("The ActiveMQ Classic driver does not manage brokers yet.");
        }
    }
}
