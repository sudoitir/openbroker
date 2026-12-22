package io.github.sudoitir.openbroker.activemq.internal.messaging;

import io.github.sudoitir.openbroker.BrokerException;
import io.github.sudoitir.openbroker.messaging.Disposition;
import io.github.sudoitir.openbroker.messaging.FlowControl;
import io.github.sudoitir.openbroker.messaging.Guarantee;
import io.github.sudoitir.openbroker.messaging.LinkState;
import io.github.sudoitir.openbroker.messaging.Message;
import io.github.sudoitir.openbroker.messaging.ProcessorOptions;
import io.github.sudoitir.openbroker.messaging.ReceiverOptions;
import io.github.sudoitir.openbroker.messaging.SendTarget;
import io.github.sudoitir.openbroker.messaging.Sender;
import io.github.sudoitir.openbroker.model.ResourceId;
import io.github.sudoitir.openbroker.model.Scope;
import io.github.sudoitir.openbroker.support.messaging.ProcessorEngine;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Function;
import org.jspecify.annotations.Nullable;

/**
 * The lanes of a processor: one {@link OpenWireReceiver} each, on a connection of its own, holding at most one
 * unsettled message. A lane pulls (prefetch 0), so no message waits in a lane's buffer while another lane is idle; the
 * broker keeps the messages of one group on one consumer, so the lanes need not.
 */
final class OpenWireLanes implements ProcessorEngine.Lanes {

    private final Links links;
    private final Scope scope;
    private final String processorId;
    private final ResourceId subscription;
    private final String selector;
    private final ProcessorOptions options;
    private final Function<SendTarget, Sender> senders;
    private final List<OpenWireReceiver> receivers = new CopyOnWriteArrayList<>();
    private final ReentrantLock deadLetterLock = new ReentrantLock();
    private @Nullable Sender deadLetter;

    OpenWireLanes(
            Links links,
            Scope scope,
            String processorId,
            ResourceId subscription,
            String selector,
            ProcessorOptions options,
            Function<SendTarget, Sender> senders) {
        this.links = links;
        this.scope = scope;
        this.processorId = processorId;
        this.subscription = subscription;
        this.selector = selector;
        this.options = options;
        this.senders = senders;
    }

    @Override
    public ProcessorEngine.Lane open(int index) {
        ReceiverOptions lane = new ReceiverOptions(
                options.receive().mode(),
                options.receive().guarantee(),
                options.receive().filter(),
                options.receive().producedAtOrBefore(),
                new FlowControl(1, 0, 0),
                options.receive().recovery());
        OpenWireReceiver receiver = OpenWireReceiver.open(
                links, scope, processorId + "-" + index, subscription, selector, lane, 0, this::policyDeadLetter);
        receivers.add(receiver);
        return new Lane(receiver, options.receive().guarantee() == Guarantee.TRANSACTED);
    }

    @Override
    public boolean pinsGroups() {
        return true;
    }

    @Override
    public LinkState state() {
        LinkState state = LinkState.OPEN;
        for (OpenWireReceiver receiver : receivers) {
            LinkState lane = receiver.state();
            if (lane == LinkState.FAILED) {
                return LinkState.FAILED;
            }
            if (lane == LinkState.RECOVERING) {
                state = LinkState.RECOVERING;
            }
        }
        return state;
    }

    @Override
    public Sender deadLetter(SendTarget target) {
        return deadLetterSender(target);
    }

    /** The sender to the policy's dead-letter target, opened on first use and shared by the lanes. */
    private Sender deadLetterSender(SendTarget target) {
        deadLetterLock.lock();
        try {
            if (deadLetter == null) {
                deadLetter = senders.apply(target);
            }
            return deadLetter;
        } finally {
            deadLetterLock.unlock();
        }
    }

    private Optional<Sender> policyDeadLetter() {
        return options.retry().deadLetter().map(this::deadLetterSender);
    }

    /** Closes what the lanes share; the lanes close themselves. */
    void close() {
        deadLetterLock.lock();
        try {
            if (deadLetter != null) {
                deadLetter.close();
                deadLetter = null;
            }
        } finally {
            deadLetterLock.unlock();
        }
    }

    private static final class Lane implements ProcessorEngine.Lane {

        private final OpenWireReceiver receiver;
        private final boolean transacted;

        Lane(OpenWireReceiver receiver, boolean transacted) {
            this.receiver = receiver;
            this.transacted = transacted;
        }

        @Override
        public Optional<Message> next(Duration timeout) throws InterruptedException {
            if (Thread.interrupted()) {
                throw new InterruptedException();
            }
            try {
                List<Message> received = receiver.receive(1, timeout);
                return received.isEmpty() ? Optional.empty() : Optional.of(received.getFirst());
            } catch (BrokerException e) {
                if (Thread.interrupted()) {
                    throw new InterruptedException();
                }
                throw e;
            }
        }

        @Override
        public void settle(Message message, Disposition disposition) {
            if (!transacted) {
                HandBack.settle(receiver::settle, message, disposition);
                return;
            }
            switch (disposition) {
                case Disposition.Accept a -> {
                    try {
                        receiver.settle(message, a);
                    } catch (RuntimeException e) {
                        handBack(e);
                        throw e;
                    }
                    receiver.commit();
                }
                case Disposition.Release r -> receiver.rollback();
                case Disposition.Reject r -> receiver.rollback();
            }
        }

        /** Ends the transaction, or the message would keep the lane's only place. */
        private void handBack(RuntimeException cause) {
            try {
                receiver.rollback();
            } catch (RuntimeException e) {
                cause.addSuppressed(e);
            }
        }

        @Override
        public Sender sender(SendTarget target) {
            return receiver.sender(target);
        }

        @Override
        public void close() {
            receiver.close();
        }
    }
}
