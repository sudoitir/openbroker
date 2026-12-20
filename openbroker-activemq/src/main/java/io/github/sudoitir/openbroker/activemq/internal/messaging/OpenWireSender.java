package io.github.sudoitir.openbroker.activemq.internal.messaging;

import io.github.sudoitir.openbroker.BrokerException;
import io.github.sudoitir.openbroker.Outcome;
import io.github.sudoitir.openbroker.Permit;
import io.github.sudoitir.openbroker.activemq.internal.Refusals;
import io.github.sudoitir.openbroker.activemq.internal.openwire.LinkErrors;
import io.github.sudoitir.openbroker.activemq.internal.openwire.MessageCodec;
import io.github.sudoitir.openbroker.messaging.DeduplicationWindow;
import io.github.sudoitir.openbroker.messaging.Guarantee;
import io.github.sudoitir.openbroker.messaging.LinkState;
import io.github.sudoitir.openbroker.messaging.Offer;
import io.github.sudoitir.openbroker.messaging.OperationInfo;
import io.github.sudoitir.openbroker.messaging.OperationType;
import io.github.sudoitir.openbroker.messaging.OutboundMessage;
import io.github.sudoitir.openbroker.messaging.SendReceipt;
import io.github.sudoitir.openbroker.messaging.Sender;
import io.github.sudoitir.openbroker.messaging.SenderOptions;
import io.github.sudoitir.openbroker.model.Scope;
import io.github.sudoitir.openbroker.support.messaging.SendPipeline;
import jakarta.jms.JMSException;
import jakarta.jms.MessageProducer;
import jakarta.jms.Session;
import java.time.Duration;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.locks.ReentrantLock;

/**
 * A sender over a {@link SendPipeline}, which bounds what is unconfirmed and writes it again after a recovery; this
 * class is its writer on an OpenWire session.
 *
 * <ul>
 *   <li>{@code AT_LEAST_ONCE}: each send waits for the broker to hold the message, so a receipt is a stored message;
 *       a connection lost with a send in flight leaves it to the recovery, which writes it again.
 *   <li>{@code AT_MOST_ONCE}: the same send, which is never written again: a loss fails the receipt {@code
 *       UNAVAILABLE}, {@code IN_DOUBT}.
 *   <li>{@code TRANSACTED}: sends join the session's transaction; {@link #commit} takes effect for all of them and
 *       fails {@code ABORTED} if the link was lost since the first of them.
 * </ul>
 *
 * Messages are durable unless they say otherwise, and an explicit non-durable message is refused under {@code
 * AT_LEAST_ONCE} and {@code TRANSACTED}.
 */
final class OpenWireSender implements Sender, OpenWireSession.Hooks<MessageProducer> {

    private final Links links;
    private final Targets.Resolved target;
    private final SenderOptions options;
    private final boolean transacted;
    private final String id = UUID.randomUUID().toString();
    private final SendPipeline pipeline;
    private final OpenWireSession<MessageProducer> core;
    private final long ceiling;
    private final ReentrantLock lock = new ReentrantLock();
    private int batchGeneration = -1;
    private boolean closed;

    /** Opens the sender's link on the serving node. */
    static OpenWireSender open(Links links, Scope scope, Targets.Resolved target, SenderOptions options) {
        OpenWireSender sender = new OpenWireSender(links, scope, target, options);
        try {
            sender.core.open("sender.open");
        } catch (RuntimeException e) {
            try {
                sender.pipeline.close();
            } finally {
                sender.discard();
            }
            throw e;
        }
        return sender;
    }

    private OpenWireSender(Links links, Scope scope, Targets.Resolved target, SenderOptions options) {
        this.links = links;
        this.target = target;
        this.options = options;
        this.transacted = options.guarantee() == Guarantee.TRANSACTED;
        this.ceiling = links.cluster().options().maxResponseBytes();
        this.core = new OpenWireSession<>(
                id,
                links,
                scope,
                new OpenWireSession.Mode(transacted, Session.AUTO_ACKNOWLEDGE, 0),
                Optional.of(target.resource()),
                options.recovery(),
                session -> session.createProducer(target.destination()),
                this);
        OperationInfo info = links.info(OperationType.SEND, target.resource(), target.subscription(), core.origin(), 1);
        this.pipeline = SendPipeline.open(id, core.origin().id(), options, info, links.engine(), this::write, cause -> {
            // The write that found the link down has already started its recovery.
        });
    }

    @Override
    public String id() {
        return id;
    }

    @Override
    public LinkState state() {
        return closed ? LinkState.CLOSED : core.state();
    }

    @Override
    public Optional<DeduplicationWindow> deduplication() {
        return Optional.empty();
    }

    @Override
    public SendReceipt send(OutboundMessage message) {
        requireDurable(message);
        return pipeline.send(message);
    }

    @Override
    public Offer offer(OutboundMessage message) {
        requireDurable(message);
        return pipeline.offer(message);
    }

    @Override
    public void flush(Duration timeout) {
        pipeline.flush(timeout);
    }

    private void requireDurable(OutboundMessage message) {
        if (options.guarantee() != Guarantee.AT_MOST_ONCE
                && message.headers().durable().filter(durable -> !durable).isPresent()) {
            throw Refusals.invalid("A message sent " + options.guarantee()
                    + " is durable; a non-durable one is refused. Leave durable unset, or send AT_MOST_ONCE.");
        }
    }

    // ---- the wire -----------------------------------------------------------

    private void write(OutboundMessage message, SendPipeline.Confirmation confirmation) {
        OpenWireSession.Attached<MessageProducer> attached = core.require();
        try {
            MessageCodec.Outgoing out = MessageCodec.write(
                    attached.session(), message, links.cluster().options().clock(), ceiling);
            attached.value().send(out.message(), out.deliveryMode(), out.priority(), out.timeToLive());
            if (transacted) {
                inBatch(attached);
            }
            confirmation.confirmed(new SendReceipt(
                    Optional.ofNullable(out.message().getJMSMessageID()),
                    Optional.empty(),
                    Optional.of(attached.served().id()),
                    false));
        } catch (JMSException e) {
            if (options.guarantee() == Guarantee.AT_LEAST_ONCE && LinkErrors.linkLevel(e)) {
                // The send is synchronous: the link broke after the message went out and before the broker's answer
                // came, so it may be stored. Reporting "not sent" would have the pipeline send it again as a first
                // send; leaving it unconfirmed has the recovery send it again and say so in the receipt.
                core.lost(
                        attached.generation(),
                        LinkErrors.down(attached.served().id(), "The link was lost: " + e.getMessage(), e));
                return;
            }
            throw fail(attached, e);
        }
    }

    /** The failure of a write: a lost link keeps the message for the recovery; a refusal ends its receipt. */
    private BrokerException fail(OpenWireSession.Attached<MessageProducer> attached, JMSException e) {
        if (LinkErrors.linkLevel(e)) {
            BrokerException down = options.guarantee() == Guarantee.AT_MOST_ONCE
                    ? LinkErrors.inDoubt(attached.served().id(), "The link was lost: " + e.getMessage(), e)
                    : LinkErrors.down(attached.served().id(), "The link was lost: " + e.getMessage(), e);
            core.lost(attached.generation(), down);
            return down;
        }
        return LinkErrors.failure(attached.served().id(), e, Optional.of(target.resource()));
    }

    private void inBatch(OpenWireSession.Attached<MessageProducer> attached) {
        lock.lock();
        try {
            if (batchGeneration >= 0 && batchGeneration != attached.generation()) {
                // The link recovered inside the transaction: what came before is gone.
                batchGeneration = Integer.MIN_VALUE;
            } else if (batchGeneration == -1) {
                batchGeneration = attached.generation();
            }
        } finally {
            lock.unlock();
        }
    }

    // ---- recovery -----------------------------------------------------------

    @Override
    public void suspended(BrokerException cause) {
        pipeline.suspend(cause);
    }

    @Override
    public void reopened(OpenWireSession.Attached<MessageProducer> attached) {
        pipeline.resume(this::write);
    }

    @Override
    public void failed(BrokerException cause) {
        pipeline.fail(cause);
    }

    // ---- the transaction ----------------------------------------------------

    @Override
    public void commit() {
        requireTransacted("commit");
        pipeline.flush(links.cluster().options().timeouts().call());
        try (Permit permit = links.admit(core.origin(), "sender.commit", Optional.of(target.resource()))) {
            try {
                OpenWireSession.Attached<MessageProducer> attached = attachedOrAbort();
                if (spoiled(attached)) {
                    rollbackQuietly(attached);
                    throw LinkErrors.rolledBack(attached.served().id());
                }
                attached.session().commit();
                permit.complete(Outcome.succeeded(), Optional.empty());
            } catch (JMSException e) {
                BrokerException failure = LinkErrors.linkLevel(e)
                        ? LinkErrors.inDoubt(
                                core.origin().id(), "The commit's outcome is unknown: " + e.getMessage(), e)
                        : LinkErrors.failure(core.origin().id(), e, Optional.of(target.resource()));
                permit.complete(Outcome.failed(failure), Optional.empty());
                throw failure;
            } catch (BrokerException e) {
                permit.complete(Outcome.failed(e), Optional.empty());
                throw e;
            }
        } finally {
            endBatch();
        }
    }

    /**
     * The attached session. A link that is down while the transaction holds sends has lost them, so the commit is
     * aborted and not merely unavailable.
     */
    private OpenWireSession.Attached<MessageProducer> attachedOrAbort() {
        try {
            return core.require();
        } catch (BrokerException e) {
            lock.lock();
            try {
                if (batchGeneration != -1) {
                    throw LinkErrors.rolledBack(core.origin().id());
                }
            } finally {
                lock.unlock();
            }
            throw e;
        }
    }

    /** Whether the link was lost since the transaction's first send. */
    private boolean spoiled(OpenWireSession.Attached<MessageProducer> attached) {
        lock.lock();
        try {
            return batchGeneration == Integer.MIN_VALUE
                    || (batchGeneration >= 0 && batchGeneration != attached.generation());
        } finally {
            lock.unlock();
        }
    }

    private static void rollbackQuietly(OpenWireSession.Attached<MessageProducer> attached) {
        try {
            attached.session().rollback();
        } catch (JMSException e) {
            // the session is replaced; the broker discards the lost transaction
        }
    }

    @Override
    public void rollback() {
        requireTransacted("roll back");
        pipeline.flush(links.cluster().options().timeouts().call());
        try {
            core.require().session().rollback();
        } catch (JMSException e) {
            throw LinkErrors.failure(core.origin().id(), e, Optional.of(target.resource()));
        } finally {
            endBatch();
        }
    }

    private void endBatch() {
        lock.lock();
        try {
            batchGeneration = -1;
        } finally {
            lock.unlock();
        }
    }

    private void requireTransacted(String what) {
        if (!transacted) {
            throw Refusals.invalid("This sender delivers each message as it is sent; it has nothing to " + what + ".");
        }
    }

    // ---- close --------------------------------------------------------------

    @Override
    public void close() {
        if (closed) {
            return;
        }
        closed = true;
        try {
            pipeline.close();
        } finally {
            discard();
        }
    }

    private void discard() {
        core.close();
        endBatch();
        links.forget(this);
    }
}
