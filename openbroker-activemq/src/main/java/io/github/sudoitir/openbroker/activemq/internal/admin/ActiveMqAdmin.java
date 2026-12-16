package io.github.sudoitir.openbroker.activemq.internal.admin;

import io.github.sudoitir.openbroker.access.Assessment;
import io.github.sudoitir.openbroker.activemq.internal.QueueAdmin;
import io.github.sudoitir.openbroker.activemq.internal.Unimplemented;
import io.github.sudoitir.openbroker.messaging.BulkOutcome;
import io.github.sudoitir.openbroker.messaging.MessageAction;
import io.github.sudoitir.openbroker.messaging.MessageRef;
import io.github.sudoitir.openbroker.model.ResourceId;
import java.util.List;
import java.util.Optional;

/** What messaging asks of management, answered by the live broker's Jolokia agent. */
final class ActiveMqAdmin implements QueueAdmin {

    private final Cluster cluster;

    ActiveMqAdmin(Cluster cluster) {
        this.cluster = cluster;
    }

    @Override
    public Assessment management() {
        return ActiveMqAccess.managementRead(cluster);
    }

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
}
