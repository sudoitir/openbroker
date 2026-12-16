package io.github.sudoitir.openbroker.activemq.internal.messaging;

import io.github.sudoitir.openbroker.activemq.internal.ClusterContext;
import io.github.sudoitir.openbroker.activemq.internal.Unimplemented;
import io.github.sudoitir.openbroker.messaging.LinkListener;
import io.github.sudoitir.openbroker.messaging.MessageHandler;
import io.github.sudoitir.openbroker.messaging.Processor;
import io.github.sudoitir.openbroker.messaging.ProcessorOptions;
import io.github.sudoitir.openbroker.messaging.Receiver;
import io.github.sudoitir.openbroker.messaging.ReceiverOptions;
import io.github.sudoitir.openbroker.messaging.SendTarget;
import io.github.sudoitir.openbroker.messaging.Sender;
import io.github.sudoitir.openbroker.messaging.SenderOptions;
import io.github.sudoitir.openbroker.messaging.Transport;
import io.github.sudoitir.openbroker.messaging.TransportCapabilities;
import io.github.sudoitir.openbroker.model.ResourceId;
import io.github.sudoitir.openbroker.model.Scope;

/** The messaging client over OpenWire connections the driver owns. */
public final class ActiveMqTransport implements Transport, AutoCloseable {

    private final ClusterContext cluster;

    public ActiveMqTransport(ClusterContext cluster) {
        this.cluster = cluster;
    }

    @Override
    public TransportCapabilities capabilities() {
        throw Unimplemented.notYet("declare its messaging capabilities");
    }

    @Override
    public Sender sender(SendTarget target, Scope scope, SenderOptions options) {
        throw Unimplemented.notYet("open senders");
    }

    @Override
    public Receiver receiver(ResourceId subscription, Scope scope, ReceiverOptions options) {
        throw Unimplemented.notYet("open receivers");
    }

    @Override
    public Processor process(ResourceId subscription, Scope scope, ProcessorOptions options, MessageHandler handler) {
        throw Unimplemented.notYet("run processors");
    }

    @Override
    public AutoCloseable watch(LinkListener listener) {
        return () -> {};
    }

    /** The connection this transport belongs to. */
    ClusterContext cluster() {
        return cluster;
    }

    @Override
    public void close() {
        // Nothing is open until links are.
    }
}
