package io.github.sudoitir.openbroker.activemq.internal.messaging;

import io.github.sudoitir.openbroker.Partial;
import io.github.sudoitir.openbroker.activemq.internal.ClusterContext;
import io.github.sudoitir.openbroker.activemq.internal.QueueAdmin;
import io.github.sudoitir.openbroker.activemq.internal.Unimplemented;
import io.github.sudoitir.openbroker.messaging.BrowsePage;
import io.github.sudoitir.openbroker.messaging.BrowseRequest;
import io.github.sudoitir.openbroker.messaging.BulkOutcome;
import io.github.sudoitir.openbroker.messaging.MessageAction;
import io.github.sudoitir.openbroker.messaging.MessageField;
import io.github.sudoitir.openbroker.messaging.MessageFilter;
import io.github.sudoitir.openbroker.messaging.Messages;
import io.github.sudoitir.openbroker.messaging.OutboundMessage;
import io.github.sudoitir.openbroker.messaging.Selection;
import io.github.sudoitir.openbroker.messaging.SendReceipt;
import io.github.sudoitir.openbroker.messaging.SendTarget;
import io.github.sudoitir.openbroker.messaging.Total;
import io.github.sudoitir.openbroker.model.ResourceId;
import io.github.sudoitir.openbroker.model.Scope;
import java.util.Map;
import java.util.Optional;

/** Browse, count, send and message actions: OpenWire for messages, {@link QueueAdmin} for what only management knows. */
public final class ActiveMqMessages implements Messages {

    private final ClusterContext cluster;
    private final QueueAdmin admin;

    public ActiveMqMessages(ClusterContext cluster, QueueAdmin admin) {
        this.cluster = cluster;
        this.admin = admin;
    }

    @Override
    public BrowsePage browse(ResourceId subscription, Scope scope, BrowseRequest request) {
        throw Unimplemented.notYet("browse");
    }

    @Override
    public Partial<Total> count(ResourceId subscription, Scope scope, Optional<MessageFilter> filter) {
        throw Unimplemented.notYet("count messages");
    }

    @Override
    public Partial<Map<String, Long>> countBy(ResourceId subscription, Scope scope, MessageField field) {
        throw Unimplemented.notYet("count messages by field");
    }

    @Override
    public SendReceipt send(SendTarget target, Scope scope, OutboundMessage message) {
        throw Unimplemented.notYet("send");
    }

    @Override
    public Partial<BulkOutcome> bulk(ResourceId subscription, Scope scope, Selection selection, MessageAction action) {
        throw Unimplemented.notYet("act on messages");
    }

    /** The connection and the management these messages use. */
    ClusterContext cluster() {
        return cluster;
    }

    QueueAdmin admin() {
        return admin;
    }
}
