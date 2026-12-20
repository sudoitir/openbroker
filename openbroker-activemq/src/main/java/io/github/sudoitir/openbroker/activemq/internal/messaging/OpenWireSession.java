package io.github.sudoitir.openbroker.activemq.internal.messaging;

import io.github.sudoitir.openbroker.BrokerException;
import io.github.sudoitir.openbroker.NodeId;
import io.github.sudoitir.openbroker.activemq.internal.NodeHandle;
import io.github.sudoitir.openbroker.activemq.internal.openwire.LinkErrors;
import io.github.sudoitir.openbroker.messaging.LinkState;
import io.github.sudoitir.openbroker.messaging.Recovery;
import io.github.sudoitir.openbroker.model.ResourceId;
import io.github.sudoitir.openbroker.model.Scope;
import io.github.sudoitir.openbroker.support.messaging.LinkSupervisor;
import jakarta.jms.JMSException;
import jakarta.jms.Session;
import java.time.Duration;
import java.util.Optional;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import org.apache.activemq.ActiveMQConnection;
import org.jspecify.annotations.Nullable;

/**
 * One link's connection and session, and what lives on them, kept open by the driver. A connection that breaks is
 * reported to the {@link LinkSupervisor}, which dials again with the recovery's backoff, on the node that served last
 * and then the others of its store group, then those of the other groups its scope names (the client's own failover
 * is not used). Each connection has one session, so a link's
 * acknowledgements and transaction are its own.
 *
 * @param <T> what the link attaches to a session: a producer, a consumer
 */
final class OpenWireSession<T> implements LinkSupervisor.Link, AutoCloseable {

    /** Creates what lives on a session. */
    @FunctionalInterface
    interface Attach<T> {
        T attach(Session session) throws JMSException;
    }

    /** What the owner of the link does as it is lost, reopened and given up. */
    interface Hooks<T> {

        /** The link was lost; called on the recovery thread before the first attempt. */
        void suspended(BrokerException cause);

        /** The link is open again on {@code attached}. */
        void reopened(Attached<T> attached);

        /** The recovery gave up. */
        void failed(BrokerException cause);
    }

    /** A session of the link, with what was attached to it. */
    record Attached<T>(ActiveMQConnection connection, Session session, T value, int generation, NodeHandle served) {}

    /**
     * How the link's session works.
     *
     * @param transacted whether sends and acknowledgements take effect on commit
     * @param acknowledge the JMS acknowledgement mode, when not transacted
     * @param prefetch the messages the broker sends a consumer ahead; 0 makes it pull
     */
    record Mode(boolean transacted, int acknowledge, int prefetch) {}

    private final String id;
    private final Links links;
    private final Scope scope;
    private final NodeHandle origin;
    private final Mode mode;
    private final Optional<ResourceId> resource;
    private final Attach<T> attach;
    private final Hooks<T> hooks;
    private final LinkSupervisor supervisor;
    private final ReentrantLock lock = new ReentrantLock();
    private final Condition changed = lock.newCondition();
    private @Nullable Attached<T> current;
    private @Nullable Attached<T> dying;
    private int generations;
    private boolean closed;

    OpenWireSession(
            String id,
            Links links,
            Scope scope,
            Mode mode,
            Optional<ResourceId> resource,
            Recovery recovery,
            Attach<T> attach,
            Hooks<T> hooks) {
        this.id = id;
        this.links = links;
        this.scope = scope;
        this.origin = links.cluster().dialOrder(scope).getFirst();
        this.mode = mode;
        this.resource = resource;
        this.attach = attach;
        this.hooks = hooks;
        this.supervisor = new LinkSupervisor(id, origin.id(), origin.openwire(), recovery, this, links.engine());
        this.supervisor.listen(event -> {
            links.fire(event);
            if (event.state() == LinkState.OPEN) {
                lostWhileReopening();
            }
        });
    }

    String id() {
        return id;
    }

    LinkState state() {
        return supervisor.state();
    }

    /** The node the link was first opened on. */
    NodeHandle origin() {
        return origin;
    }

    /** Opens the link's first connection on the serving node, admitted by the caller's interceptor. */
    void open(String operation) {
        attachOn(Optional.of(operation));
    }

    /** The session now serving, or empty while the link recovers. */
    Optional<Attached<T>> tryCurrent() {
        lock.lock();
        try {
            return Optional.ofNullable(current);
        } finally {
            lock.unlock();
        }
    }

    /** The session now serving; unavailable and not sent while the link recovers. */
    Attached<T> require() {
        lock.lock();
        try {
            if (closed) {
                throw LinkErrors.closed(origin.id(), "link");
            }
            if (current == null) {
                throw LinkErrors.down(
                        origin.id(),
                        supervisor.state() == LinkState.FAILED
                                ? "The link could not be recovered."
                                : "The link is recovering.",
                        null);
            }
            return current;
        } finally {
            lock.unlock();
        }
    }

    /** Waits up to {@code timeout} for the link to be open; empty if it is not by then, or is closed. */
    Optional<Attached<T>> awaitOpen(Duration timeout) {
        long remaining = timeout.toNanos();
        lock.lock();
        try {
            while (current == null && !closed && remaining > 0) {
                remaining = changed.awaitNanos(remaining);
            }
            return Optional.ofNullable(current);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return Optional.empty();
        } finally {
            lock.unlock();
        }
    }

    /** The generation of the session now serving, or -1. */
    int generation() {
        lock.lock();
        try {
            return current == null ? -1 : current.generation();
        } finally {
            lock.unlock();
        }
    }

    /** The link broke on the session of {@code generation}; ignored when it is not the one serving. */
    void lost(int generation, BrokerException cause) {
        lock.lock();
        try {
            if (current == null || current.generation() != generation) {
                return;
            }
            dying = current;
            current = null;
        } finally {
            lock.unlock();
        }
        supervisor.lost(cause);
    }

    /**
     * A loss that comes after the new session is attached and before the supervisor calls the link open is ignored by
     * the supervisor, which is still recovering. When it reports the link open, a link without a session is such a
     * loss, and starts the recovery again.
     */
    private void lostWhileReopening() {
        boolean dead;
        lock.lock();
        try {
            dead = current == null && !closed;
        } finally {
            lock.unlock();
        }
        if (dead) {
            supervisor.lost(LinkErrors.down(origin.id(), "The link was lost as it reopened.", null));
        }
    }

    private Attached<T> attachOn(Optional<String> operation) {
        Serving.Dialed dialed = Serving.dial(links, scope, mode.prefetch(), operation, resource);
        ActiveMQConnection connection = dialed.connection();
        NodeHandle node = dialed.node();
        Attached<T> attached;
        try {
            Session session = connection.createSession(mode.transacted(), mode.acknowledge());
            T value = attach.attach(session);
            lock.lock();
            try {
                if (closed) {
                    throw LinkErrors.closed(origin.id(), "link");
                }
                attached = new Attached<>(connection, session, value, ++generations, node);
                current = attached;
                changed.signalAll();
            } finally {
                lock.unlock();
            }
        } catch (JMSException e) {
            closeQuietly(connection);
            throw LinkErrors.failure(node.id(), e, resource);
        } catch (RuntimeException e) {
            closeQuietly(connection);
            throw e;
        }
        int generation = attached.generation();
        boolean listening = true;
        try {
            connection.setExceptionListener(e -> lost(generation, LinkErrors.failure(node.id(), e, resource)));
        } catch (JMSException e) {
            listening = false;
        }
        if (!listening || connection.isClosed() || connection.isTransportFailed()) {
            lost(generation, LinkErrors.down(node.id(), "The connection closed as the link opened.", null));
        }
        return attached;
    }

    @Override
    public NodeId reopen() {
        Attached<T> attached = attachOn(Optional.empty());
        hooks.reopened(attached);
        return attached.served().id();
    }

    @Override
    public void suspended(BrokerException cause) {
        Attached<T> old;
        lock.lock();
        try {
            old = dying;
            dying = null;
            if (current != null) {
                old = current;
                current = null;
            }
        } finally {
            lock.unlock();
        }
        hooks.suspended(cause);
        if (old != null) {
            ActiveMQConnection stale = old.connection();
            // Closing a connection to a broker that is gone can wait out the close timeout; the recovery does not.
            links.engine().start("openbroker-close-" + id, () -> closeQuietly(stale));
        }
    }

    @Override
    public void failed(BrokerException cause) {
        hooks.failed(cause);
    }

    @Override
    public void close() {
        Attached<T> serving;
        Attached<T> stale;
        lock.lock();
        try {
            closed = true;
            serving = current;
            stale = dying;
            current = null;
            dying = null;
            changed.signalAll();
        } finally {
            lock.unlock();
        }
        supervisor.close();
        if (serving != null) {
            closeQuietly(serving.connection());
        }
        if (stale != null) {
            closeQuietly(stale.connection());
        }
    }

    static void closeQuietly(ActiveMQConnection connection) {
        try {
            connection.close();
        } catch (JMSException | RuntimeException e) {
            // the connection is already broken; nothing is left to release
        }
    }
}
