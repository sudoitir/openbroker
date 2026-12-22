package io.github.sudoitir.openbroker.activemq.internal.messaging;

import io.github.sudoitir.openbroker.BrokerException;
import io.github.sudoitir.openbroker.Outcome;
import io.github.sudoitir.openbroker.Permit;
import io.github.sudoitir.openbroker.activemq.internal.Refusals;
import io.github.sudoitir.openbroker.activemq.internal.Unimplemented;
import io.github.sudoitir.openbroker.activemq.internal.openwire.DestinationNames;
import io.github.sudoitir.openbroker.activemq.internal.openwire.LinkErrors;
import io.github.sudoitir.openbroker.activemq.internal.openwire.MessageCodec;
import io.github.sudoitir.openbroker.activemq.internal.openwire.PoisonAck;
import io.github.sudoitir.openbroker.messaging.DeduplicationWindow;
import io.github.sudoitir.openbroker.messaging.Disposition;
import io.github.sudoitir.openbroker.messaging.Guarantee;
import io.github.sudoitir.openbroker.messaging.LinkState;
import io.github.sudoitir.openbroker.messaging.Message;
import io.github.sudoitir.openbroker.messaging.MessagingObserver;
import io.github.sudoitir.openbroker.messaging.Observation;
import io.github.sudoitir.openbroker.messaging.Offer;
import io.github.sudoitir.openbroker.messaging.OperationInfo;
import io.github.sudoitir.openbroker.messaging.OperationType;
import io.github.sudoitir.openbroker.messaging.OutboundMessage;
import io.github.sudoitir.openbroker.messaging.ReceiveMode;
import io.github.sudoitir.openbroker.messaging.Receiver;
import io.github.sudoitir.openbroker.messaging.ReceiverOptions;
import io.github.sudoitir.openbroker.messaging.SendReceipt;
import io.github.sudoitir.openbroker.messaging.SendTarget;
import io.github.sudoitir.openbroker.messaging.Sender;
import io.github.sudoitir.openbroker.model.ResourceId;
import io.github.sudoitir.openbroker.model.Scope;
import jakarta.jms.JMSException;
import jakarta.jms.MessageConsumer;
import jakarta.jms.MessageProducer;
import jakarta.jms.Queue;
import jakarta.jms.QueueBrowser;
import jakarta.jms.Session;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.Enumeration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.PriorityQueue;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;
import java.util.function.Supplier;
import org.apache.activemq.ActiveMQMessageConsumer;
import org.apache.activemq.ActiveMQSession;
import org.apache.activemq.command.ActiveMQMessage;
import org.jspecify.annotations.Nullable;

/**
 * A receiver on one queue, over an OpenWire connection the driver reopens after a loss.
 *
 * <p>How each guarantee settles:
 *
 * <ul>
 *   <li>{@code AT_LEAST_ONCE}: the session acknowledges each message on its own. {@code Accept} acknowledges the
 *       message. {@code Release} without a delay reopens the consumer, which hands back everything the receiver holds
 *       unsettled to the broker; the broker counts it a delivery. {@code Release} with a delay keeps the message
 *       unacknowledged and hands it out again from this receiver once it is due: no broker scheduler is needed. {@code
 *       Reject} sends a copy to the dead-letter target and acknowledges the original; with no target the consumer
 *       acknowledges it as poisoned, so the broker's own dead-letter strategy applies.
 *   <li>{@code AT_MOST_ONCE}: the broker counts a message acknowledged as it delivers it. {@code Accept} does
 *       nothing; releasing or rejecting is refused.
 *   <li>{@code TRANSACTED}: settlements take effect on {@link #commit}; a release or reject is refused, since the
 *       transaction decides.
 * </ul>
 *
 * A message handed out before the link recovered is settled with {@code DELIVERY_STALE}: the broker delivers it again.
 * A transaction the loss ended commits as {@code ABORTED}.
 */
final class OpenWireReceiver implements Receiver, OpenWireSession.Hooks<OpenWireReceiver.Source> {

    private static final int SPOILED = Integer.MIN_VALUE;

    /** How long a receive waits for each message after the first, so one that is still arriving is not missed. */
    private static final long FOLLOW_UP_MILLIS = 50;

    /** What a link attaches to its session: a consumer, or a browser for a receiver that only reads. */
    static final class Source {
        final AtomicReference<@Nullable MessageConsumer> consumer = new AtomicReference<>();
        final AtomicReference<@Nullable Enumeration<?>> rows = new AtomicReference<>();
    }

    /** How long a receive that waits for a delay goes without looking whether the link is lost or closed. */
    private static final Duration PARK = Duration.ofMillis(100);

    private record Held(jakarta.jms.Message jms, Message message, int generation) {}

    private record Delayed(String position, int generation, long dueNanos, boolean counted) {}

    private final Links links;
    private final String id;
    private final ResourceId subscription;
    private final Queue queue;
    private final String selector;
    private final ReceiverOptions options;
    private final boolean transacted;
    private final boolean browse;
    private final boolean preAcknowledged;
    private final Supplier<Optional<Sender>> deadLetterTarget;
    private final long ceiling;
    private final Map<String, Held> unsettled = new LinkedHashMap<>();
    private final PriorityQueue<Delayed> delayed = new PriorityQueue<>(Comparator.comparingLong(Delayed::dueNanos));
    private final OperationInfo receiveInfo;
    private final OperationInfo settleInfo;
    private final OpenWireSession<Source> core;
    private int txGeneration = -1;
    private volatile boolean closed;

    /**
     * Opens the receiver's link on the serving node.
     *
     * @param prefetch the messages the broker may send ahead; 0 makes the consumer pull
     * @param deadLetterTarget where a rejected message goes, when the caller named one
     */
    static OpenWireReceiver open(
            Links links,
            Scope scope,
            String id,
            ResourceId subscription,
            String selector,
            ReceiverOptions options,
            int prefetch,
            Supplier<Optional<Sender>> deadLetterTarget) {
        OpenWireReceiver receiver =
                new OpenWireReceiver(links, scope, id, subscription, selector, options, prefetch, deadLetterTarget);
        try {
            receiver.core.open("receiver.open");
        } catch (RuntimeException e) {
            receiver.discard();
            throw e;
        }
        return receiver;
    }

    private OpenWireReceiver(
            Links links,
            Scope scope,
            String id,
            ResourceId subscription,
            String selector,
            ReceiverOptions options,
            int prefetch,
            Supplier<Optional<Sender>> deadLetterTarget) {
        this.links = links;
        this.id = id;
        this.subscription = subscription;
        this.queue = DestinationNames.queue(subscription);
        this.selector = selector;
        this.options = options;
        this.transacted = options.guarantee() == Guarantee.TRANSACTED;
        this.browse = options.mode() == ReceiveMode.BROWSE;
        this.preAcknowledged = options.guarantee() == Guarantee.AT_MOST_ONCE && !browse;
        this.deadLetterTarget = deadLetterTarget;
        this.ceiling = links.cluster().options().maxResponseBytes();
        int ack = transacted
                ? Session.SESSION_TRANSACTED
                : preAcknowledged || browse ? Session.AUTO_ACKNOWLEDGE : ActiveMQSession.INDIVIDUAL_ACKNOWLEDGE;
        this.core = new OpenWireSession<>(
                id,
                links,
                scope,
                new OpenWireSession.Mode(transacted, ack, prefetch),
                Optional.of(subscription),
                options.recovery(),
                this::attach,
                this);
        this.receiveInfo = links.info(OperationType.RECEIVE, subscription, Optional.of(subscription), core.origin(), 0);
        this.settleInfo = links.info(OperationType.SETTLE, subscription, Optional.of(subscription), core.origin(), 1);
    }

    private Source attach(Session session) throws JMSException {
        Source source = new Source();
        String filter = selector.isEmpty() ? null : selector;
        if (browse) {
            QueueBrowser browser = session.createBrowser(queue, filter);
            source.rows.set(browser.getEnumeration());
        } else {
            source.consumer.set(session.createConsumer(queue, filter));
        }
        return source;
    }

    @Override
    public String id() {
        return id;
    }

    @Override
    public LinkState state() {
        return closed ? LinkState.CLOSED : core.state();
    }

    // ---- receive ------------------------------------------------------------

    @Override
    public List<Message> receive(int max, Duration timeout) {
        if (closed) {
            throw LinkErrors.closed(core.origin().id(), "receiver");
        }
        Optional<OpenWireSession.Attached<Source>> serving = core.tryCurrent();
        if (serving.isEmpty()) {
            serving = core.awaitOpen(timeout);
            if (serving.isEmpty()) {
                if (core.state() == LinkState.FAILED) {
                    core.require();
                }
                return List.of();
            }
        }
        OpenWireSession.Attached<Source> attached = serving.get();
        // A delayed message is still unsettled, so it holds a place; it is handed out again without taking another.
        int room = preAcknowledged ? max : Math.min(max, options.flow().maxUnsettled() - unsettledOn(attached));
        if (room <= 0 && delayed.isEmpty()) {
            return List.of();
        }
        MessagingObserver observer = links.cluster().options().observer();
        Observation observation = observer == MessagingObserver.none() ? null : observer.onReceive(receiveInfo);
        List<Message> out = new ArrayList<>();
        BrokerException failure = null;
        try {
            collect(attached, max, Math.max(room, 0), timeout, out);
        } catch (JMSException e) {
            if (LinkErrors.linkLevel(e)) {
                core.lost(
                        attached.generation(), LinkErrors.failure(core.origin().id(), e, Optional.of(subscription)));
            } else {
                failure = LinkErrors.failure(attached.served().id(), e, Optional.of(subscription));
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        if (observation != null) {
            observation.received(out);
            observation.end(failure);
        }
        if (failure != null && out.isEmpty()) {
            throw failure;
        }
        return out;
    }

    /**
     * The messages the serving session waits on. One of a lost session takes no place: the broker delivers it again, and
     * a settle that failed as the link broke never comes back to free it.
     */
    private int unsettledOn(OpenWireSession.Attached<Source> attached) {
        return (int) unsettled.values().stream()
                .filter(held -> held.generation() == attached.generation())
                .count();
    }

    /** Waits up to {@code timeout} for a first message, then takes what is already there, up to {@code room}. */
    private void collect(
            OpenWireSession.Attached<Source> attached, int max, int fresh, Duration timeout, List<Message> out)
            throws JMSException, IOException {
        long until = System.nanoTime() + timeout.toNanos();
        while (out.isEmpty()) {
            // The broker delivers what a lost session held again, so its delays are void.
            delayed.removeIf(d -> d.generation() != attached.generation());
            dueDelayed(max, out);
            if (!out.isEmpty()) {
                break;
            }
            long remaining = until - System.nanoTime();
            if (remaining <= 0) {
                break;
            }
            long wait = remaining;
            if (!delayed.isEmpty()) {
                wait = Math.min(wait, delayed.peek().dueNanos() - System.nanoTime());
            }
            if (fresh <= 0) {
                // Every place is taken by a delayed message: only one that falls due can be handed out.
                if (delayed.isEmpty()
                        || !serving(attached)
                        || Thread.currentThread().isInterrupted()) {
                    return;
                }
                LockSupport.parkNanos(Math.min(wait, PARK.toNanos()));
                continue;
            }
            jakarta.jms.Message next =
                    poll(attached, Math.max(1, Duration.ofNanos(wait).toMillis()));
            if (next != null) {
                out.add(hold(attached, next));
            } else if (browse) {
                return;
            }
        }
        while (out.size() < fresh) {
            // A pulling consumer's no-wait receive can answer empty while a large message is still on its way.
            jakarta.jms.Message next = poll(attached, FOLLOW_UP_MILLIS);
            if (next == null) {
                break;
            }
            out.add(hold(attached, next));
        }
    }

    private boolean serving(OpenWireSession.Attached<Source> attached) {
        return !closed
                && core.tryCurrent()
                        .filter(now -> now.generation() == attached.generation())
                        .isPresent();
    }

    /** The next message: waiting up to {@code millis}, or only what is ready when it is 0. */
    private jakarta.jms.@Nullable Message poll(OpenWireSession.Attached<Source> attached, long millis)
            throws JMSException {
        Source source = attached.value();
        Enumeration<?> rows = source.rows.get();
        if (rows != null) {
            return rows.hasMoreElements() ? (jakarta.jms.Message) rows.nextElement() : null;
        }
        MessageConsumer consumer = source.consumer.get();
        return millis == 0 ? consumer.receiveNoWait() : consumer.receive(millis);
    }

    private void dueDelayed(int room, List<Message> out) {
        long now = System.nanoTime();
        while (out.size() < room && !delayed.isEmpty() && delayed.peek().dueNanos() - now <= 0) {
            Delayed due = delayed.poll();
            Held held = unsettled.get(due.position());
            if (held != null) {
                Message again = Copies.reattempt(held.message(), due.counted());
                unsettled.put(due.position(), new Held(held.jms(), again, held.generation()));
                out.add(again);
            }
        }
    }

    private Message hold(OpenWireSession.Attached<Source> attached, jakarta.jms.Message jms)
            throws JMSException, IOException {
        Message message = MessageCodec.read(jms, subscription, attached.served().id(), ceiling);
        if (!preAcknowledged && !browse) {
            unsettled.put(message.ref().position(), new Held(jms, message, attached.generation()));
        }
        if (transacted) {
            touch(attached.generation());
        }
        return message;
    }

    // ---- settle -------------------------------------------------------------

    @Override
    public void settle(Message message, Disposition disposition) {
        String position = message.ref().position();
        Held held = unsettled.get(position);
        if (held == null) {
            if ((preAcknowledged || browse) && disposition instanceof Disposition.Accept) {
                return;
            }
            if (preAcknowledged || browse) {
                throw refused(disposition);
            }
            throw Refusals.invalid("This receiver holds no unsettled message " + position + ".");
        }
        if (held.message() != message) {
            // It was delivered again since: only the newer delivery can be settled.
            throw LinkErrors.stale(core.origin().id());
        }
        MessagingObserver observer = links.cluster().options().observer();
        Observation observation =
                observer == MessagingObserver.none() ? null : observer.onSettle(settleInfo, message, disposition);
        BrokerException failure = null;
        try {
            settle(held, disposition);
        } catch (BrokerException e) {
            failure = e;
            throw e;
        } finally {
            if (observation != null) {
                observation.end(failure);
            }
        }
    }

    private void settle(Held held, Disposition disposition) {
        String position = held.message().ref().position();
        OpenWireSession.Attached<Source> attached = core.tryCurrent()
                .filter(a -> a.generation() == held.generation())
                .orElse(null);
        if (attached == null) {
            drop(position);
            throw LinkErrors.stale(core.origin().id());
        }
        try {
            switch (disposition) {
                case Disposition.Accept a -> {
                    if (!transacted) {
                        held.jms().acknowledge();
                    }
                    drop(position);
                }
                case Disposition.Release r when transacted -> throw refused(r);
                case Disposition.Reject r when transacted -> throw refused(r);
                case Disposition.Release r
                when r.delay().isPresent() ->
                    delayed.add(new Delayed(
                            position,
                            held.generation(),
                            System.nanoTime() + r.delay().get().toNanos(),
                            r.deliveryFailed()));
                case Disposition.Release r -> reopenConsumer(attached);
                case Disposition.Reject r -> {
                    deadLetter(attached, held, r.reason().orElse("rejected"));
                    drop(position);
                }
            }
        } catch (JMSException e) {
            if (LinkErrors.linkLevel(e)) {
                drop(position);
            }
            throw failure(attached, e);
        }
        delayed.removeIf(d -> !unsettled.containsKey(d.position()));
    }

    private BrokerException refused(Disposition disposition) {
        String what = disposition instanceof Disposition.Reject ? "reject a message" : "release a message";
        if (transacted) {
            return Refusals.invalid(
                    "A transacted receiver cannot " + what + "; it settles its batch with commit or rollback.");
        }
        return Refusals.invalid("An AT_MOST_ONCE or browsing receiver's messages are settled when they are delivered;"
                + " there is nothing to " + what.substring(0, what.indexOf(' ')) + ".");
    }

    private BrokerException failure(OpenWireSession.Attached<Source> attached, JMSException e) {
        BrokerException failure = LinkErrors.failure(attached.served().id(), e, Optional.of(subscription));
        if (LinkErrors.linkLevel(e)) {
            core.lost(attached.generation(), failure);
        }
        return failure;
    }

    private void drop(String position) {
        unsettled.remove(position);
    }

    /**
     * Hands every unsettled message back to the broker by closing the consumer and opening another on the same
     * session; the broker delivers them again and counts the delivery.
     */
    private void reopenConsumer(OpenWireSession.Attached<Source> attached) throws JMSException {
        Source source = attached.value();
        MessageConsumer old = source.consumer.get();
        if (old != null) {
            old.close();
        }
        source.consumer.set(attached.session().createConsumer(queue, selector.isEmpty() ? null : selector));
        clear();
    }

    private void clear() {
        unsettled.clear();
        delayed.clear();
    }

    /** Sends the message to the dead-letter target, then acknowledges the original; with no target, poisons it. */
    private void deadLetter(OpenWireSession.Attached<Source> attached, Held held, String reason) throws JMSException {
        Optional<Sender> target = deadLetterTarget.get();
        if (target.isPresent()) {
            target.get().send(Copies.deadLetter(held.message(), reason));
            held.jms().acknowledge();
            return;
        }
        if (!(held.jms() instanceof ActiveMQMessage active)
                || !(attached.value().consumer.get() instanceof ActiveMQMessageConsumer consumer)
                || !(attached.session() instanceof ActiveMQSession session)) {
            throw Unimplemented.of("dead-letter a message without a dead-letter target on this connection");
        }
        PoisonAck.send(session, consumer, active, reason);
    }

    // ---- transaction --------------------------------------------------------

    /** Notes the generation a transaction's first work was done on; work on another spoils it. */
    private void touch(int generation) {
        if (txGeneration == -1) {
            txGeneration = generation;
        } else if (txGeneration != generation) {
            txGeneration = SPOILED;
        }
    }

    @Override
    public void commit() {
        if (!transacted) {
            throw Refusals.invalid("This receiver settles each message; it has no batch to commit.");
        }
        try (Permit permit = links.admit(core.origin(), "receiver.commit", Optional.of(subscription))) {
            try {
                Optional<OpenWireSession.Attached<Source>> serving = core.tryCurrent();
                if (serving.isEmpty() && txGeneration != -1) {
                    throw LinkErrors.rolledBack(core.origin().id());
                }
                OpenWireSession.Attached<Source> attached = core.require();
                if (txGeneration != -1 && txGeneration != attached.generation()) {
                    attached.session().rollback();
                    throw LinkErrors.rolledBack(attached.served().id());
                }
                attached.session().commit();
                permit.complete(Outcome.succeeded(), Optional.empty());
            } catch (JMSException e) {
                BrokerException failure = LinkErrors.linkLevel(e)
                        ? LinkErrors.inDoubt(
                                core.origin().id(), "The commit's outcome is unknown: " + e.getMessage(), e)
                        : LinkErrors.failure(core.origin().id(), e, Optional.of(subscription));
                permit.complete(Outcome.failed(failure), Optional.empty());
                throw failure;
            } catch (BrokerException e) {
                permit.complete(Outcome.failed(e), Optional.empty());
                throw e;
            }
        } finally {
            endTransaction();
        }
    }

    @Override
    public void rollback() {
        try {
            Optional<OpenWireSession.Attached<Source>> serving = core.tryCurrent();
            if (serving.isPresent()) {
                serving.get().session().rollback();
            }
        } catch (JMSException e) {
            throw LinkErrors.failure(core.origin().id(), e, Optional.of(subscription));
        } finally {
            endTransaction();
        }
    }

    private void endTransaction() {
        clear();
        txGeneration = -1;
    }

    // ---- joined sender ------------------------------------------------------

    @Override
    public Sender sender(SendTarget target) {
        if (!transacted) {
            throw Refusals.invalid("Only a TRANSACTED receiver has a transaction to join a sender to.");
        }
        return new Joined(Targets.resolve(target));
    }

    /** Sends on the receiver's session, in its transaction; committed and rolled back with it. */
    private final class Joined implements Sender {

        private final Targets.Resolved target;
        private final String joinedId = UUID.randomUUID().toString();
        private @Nullable MessageProducer producer;
        private int producerGeneration = -1;

        Joined(Targets.Resolved target) {
            this.target = target;
        }

        @Override
        public String id() {
            return joinedId;
        }

        @Override
        public LinkState state() {
            return OpenWireReceiver.this.state();
        }

        @Override
        public Optional<DeduplicationWindow> deduplication() {
            return Optional.empty();
        }

        @Override
        public SendReceipt send(OutboundMessage message) {
            if (message.headers().durable().filter(durable -> !durable).isPresent()) {
                throw Refusals.invalid("A message sent in a transaction is durable; a non-durable one is refused.");
            }
            OpenWireSession.Attached<Source> attached = core.require();
            try {
                if (producer == null || producerGeneration != attached.generation()) {
                    producer = attached.session().createProducer(target.destination());
                    producerGeneration = attached.generation();
                }
                MessageCodec.Outgoing out = MessageCodec.write(
                        attached.session(), message, links.cluster().options().clock(), ceiling);
                producer.send(out.message(), out.deliveryMode(), out.priority(), out.timeToLive());
                touch(attached.generation());
                return new SendReceipt(
                        Optional.ofNullable(out.message().getJMSMessageID()),
                        Optional.empty(),
                        Optional.of(attached.served().id()),
                        false);
            } catch (JMSException e) {
                throw failure(attached, e);
            }
        }

        @Override
        public Offer offer(OutboundMessage message) {
            return new Offer.Accepted(CompletableFuture.completedFuture(send(message)));
        }

        @Override
        public void flush(Duration timeout) {
            // each send is written in the transaction before it returns
        }

        @Override
        public void commit() {
            throw Refusals.invalid("A joined sender commits with its receiver.");
        }

        @Override
        public void rollback() {
            throw Refusals.invalid("A joined sender rolls back with its receiver.");
        }

        @Override
        public void close() {
            // the producer lives on the receiver's session
        }
    }

    // ---- recovery and close -------------------------------------------------

    @Override
    public void suspended(BrokerException cause) {
        // What was handed out belongs to the lost connection; settling it is DELIVERY_STALE.
    }

    @Override
    public void reopened(OpenWireSession.Attached<Source> attached) {
        // The consumer was recreated with the session; reading goes on from it.
    }

    @Override
    public void failed(BrokerException cause) {
        // The link is FAILED; reads and settles report it.
    }

    @Override
    public void close() {
        if (closed) {
            return;
        }
        closed = true;
        discard();
    }

    private void discard() {
        // The broker hands back whatever the connection holds unsettled.
        core.close();
        clear();
        links.forget(this);
    }
}
