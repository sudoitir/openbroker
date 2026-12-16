package io.github.sudoitir.openbroker.activemq.internal.admin;

import io.github.sudoitir.openbroker.NodeId;
import io.github.sudoitir.openbroker.activemq.ActiveMqKinds;
import io.github.sudoitir.openbroker.model.ResourceQuery;
import io.github.sudoitir.openbroker.model.Scope;
import io.github.sudoitir.openbroker.notification.NotificationListener;
import io.github.sudoitir.openbroker.notification.Notifications;
import io.github.sudoitir.openbroker.notification.StreamState;
import io.github.sudoitir.openbroker.support.PollingNotifications;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Changes read by polling the listings of queues, topics and consumers, every {@code activemq.watch_interval}
 * (the interval is read when a subscription starts); {@link ConsumerWatch} adds the consumers that attach and detach. A first read reports a gap rather than a flood of creations,
 * and a node that cannot be read reports a gap when it comes back. The broker's advisory topics would push these
 * as they happen, but a read of them is an administrator's right, and a subscription made while disconnected
 * misses what happened meanwhile; polling needs neither.
 */
public final class ActiveMqNotifications implements Notifications {

    private static final int BUFFER = 1024;

    private final Cluster cluster;
    private final ActiveMqResources resources;
    private final Set<Subscription> open = ConcurrentHashMap.newKeySet();

    /** One running poll: the notifications it reads state from, and the handle that stops it. */
    private record Subscription(Notifications polling, AutoCloseable handle) {}

    ActiveMqNotifications(Cluster cluster, ActiveMqResources resources) {
        this.cluster = cluster;
        this.resources = resources;
    }

    @Override
    public AutoCloseable subscribe(Scope scope, NotificationListener listener) {
        Notifications polling = new PollingNotifications(
                resources,
                List.of(
                        ResourceQuery.of(ActiveMqKinds.QUEUE),
                        ResourceQuery.of(ActiveMqKinds.TOPIC),
                        ResourceQuery.of(ActiveMqKinds.CONSUMER)),
                cluster.context().watchInterval(),
                cluster.options().clock(),
                BUFFER);
        AutoCloseable polls = polling.subscribe(scope, listener);
        ConsumerWatch consumers = new ConsumerWatch(
                resources,
                scope,
                listener,
                cluster.options().clock(),
                cluster.context().watchInterval());
        Subscription subscription = new Subscription(polling, () -> {
            consumers.close();
            polls.close();
        });
        open.add(subscription);
        return () -> {
            open.remove(subscription);
            subscription.handle().close();
        };
    }

    @Override
    public Map<NodeId, StreamState> state() {
        Map<NodeId, StreamState> merged = new HashMap<>();
        for (Subscription subscription : open) {
            merged.putAll(subscription.polling().state());
        }
        return Map.copyOf(merged);
    }

    /** Stops every subscription still running; the connection calls it as it closes. */
    void closeAll() {
        for (Subscription subscription : open) {
            open.remove(subscription);
            try {
                subscription.handle().close();
            } catch (Exception e) {
                // Closing a poll stops a timer; nothing a closing connection can do about a failure.
            }
        }
    }
}
