package io.github.sudoitir.openbroker.activemq.internal.messaging;

import io.github.sudoitir.openbroker.access.Assessment;
import io.github.sudoitir.openbroker.access.Capability;
import io.github.sudoitir.openbroker.activemq.internal.ClusterContext;
import io.github.sudoitir.openbroker.activemq.internal.MessagingPlane;
import io.github.sudoitir.openbroker.activemq.internal.QueueAdmin;
import io.github.sudoitir.openbroker.messaging.Messages;
import io.github.sudoitir.openbroker.messaging.Transport;
import io.github.sudoitir.openbroker.model.ResourceId;
import java.util.Optional;

/** The messaging plane of one connection: its transport and its messages facet. */
public final class ActiveMqMessaging implements MessagingPlane {

    private final ActiveMqTransport transport;
    private final ActiveMqMessages messages;

    public ActiveMqMessaging(ClusterContext cluster, QueueAdmin admin) {
        this.transport = new ActiveMqTransport(cluster);
        this.messages = new ActiveMqMessages(cluster, admin);
    }

    @Override
    public Messages messages() {
        return messages;
    }

    @Override
    public Transport transport() {
        return transport;
    }

    @Override
    public Optional<Assessment> assess(Capability capability, Optional<ResourceId> resource) {
        if (capability.equals(Capability.BROWSE)
                || capability.equals(Capability.SEND)
                || capability.equals(Capability.RECEIVE)) {
            return Optional.of(Assessment.unknown("The ActiveMQ Classic driver does not judge messaging access yet."));
        }
        return Optional.empty();
    }

    @Override
    public void close() {
        try {
            transport.close();
        } finally {
            messages.close();
        }
    }
}
