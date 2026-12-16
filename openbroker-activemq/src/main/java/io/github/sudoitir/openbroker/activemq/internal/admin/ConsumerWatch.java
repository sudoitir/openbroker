package io.github.sudoitir.openbroker.activemq.internal.admin;

import io.github.sudoitir.openbroker.NodeId;
import io.github.sudoitir.openbroker.NodeOutcome;
import io.github.sudoitir.openbroker.Partial;
import io.github.sudoitir.openbroker.activemq.ActiveMqKinds;
import io.github.sudoitir.openbroker.model.Attributes;
import io.github.sudoitir.openbroker.model.Resource;
import io.github.sudoitir.openbroker.model.ResourceId;
import io.github.sudoitir.openbroker.model.ResourcePage;
import io.github.sudoitir.openbroker.model.ResourceQuery;
import io.github.sudoitir.openbroker.model.Scope;
import io.github.sudoitir.openbroker.model.StandardAttributes;
import io.github.sudoitir.openbroker.notification.BrokerEvent;
import io.github.sudoitir.openbroker.notification.EventTypes;
import io.github.sudoitir.openbroker.notification.NotificationListener;
import io.github.sudoitir.openbroker.support.NotificationDispatcher;
import java.time.Clock;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import org.jspecify.annotations.Nullable;

/**
 * Polls the consumer listing every {@code activemq.watch_interval} and emits {@code CONSUMER_ATTACHED} and {@code
 * CONSUMER_DETACHED} with the subscription attribute, beside the polling notifications of resources. The first read
 * only learns who is there, so a consumer that attaches afterwards is always seen as new; a read that fails is skipped,
 * and the next one is compared with the last that worked.
 */
final class ConsumerWatch implements AutoCloseable {

    private static final int BUFFER = 1024;

    private record Attachment(NodeId node, Resource consumer) {}

    private final ActiveMqResources resources;
    private final Scope scope;
    private final Clock clock;
    private final NotificationDispatcher dispatcher;
    private final ScheduledExecutorService timer = Executors.newSingleThreadScheduledExecutor(
            Thread.ofPlatform().daemon().name("openbroker-activemq-consumers").factory());
    private @Nullable Map<String, Attachment> known;

    ConsumerWatch(
            ActiveMqResources resources, Scope scope, NotificationListener listener, Clock clock, Duration interval) {
        this.resources = resources;
        this.scope = scope;
        this.clock = clock;
        this.dispatcher = new NotificationDispatcher(listener, BUFFER, clock, r -> r);
        timer.scheduleWithFixedDelay(this::cycle, 0, interval.toMillis(), TimeUnit.MILLISECONDS);
    }

    private void cycle() {
        Map<String, Attachment> now;
        try {
            now = read();
        } catch (RuntimeException e) {
            return; // The next cycle reads again; what changed meanwhile shows then.
        }
        Map<String, Attachment> before = known;
        if (before != null) {
            now.forEach((key, a) -> {
                if (!before.containsKey(key)) {
                    emit(EventTypes.CONSUMER_ATTACHED, a);
                }
            });
            before.forEach((key, a) -> {
                if (!now.containsKey(key)) {
                    emit(EventTypes.CONSUMER_DETACHED, a);
                }
            });
        }
        known = now;
    }

    /** The consumers every node that answered lists, or a failure when none did. */
    private Map<String, Attachment> read() {
        Partial<ResourcePage> page =
                resources.read(ResourceQuery.of(ActiveMqKinds.CONSUMER).in(scope));
        if (page.outcomes().values().stream().noneMatch(o -> o == NodeOutcome.APPLIED)
                || !page.failures().isEmpty()) {
            throw new IllegalStateException("The consumer listing is incomplete: " + page.failures());
        }
        Map<String, Attachment> out = new HashMap<>();
        for (Resource consumer : page.value().items()) {
            NodeId node = consumer.placements().isEmpty()
                    ? page.outcomes().keySet().iterator().next()
                    : consumer.placements().getFirst().node();
            out.put(node + "\u0000" + consumer.id().format(), new Attachment(node, consumer));
        }
        return out;
    }

    private void emit(String type, Attachment a) {
        Optional<ResourceId> subscription = a.consumer().attributes().get(StandardAttributes.SUBSCRIPTION);
        Attributes.Builder data = Attributes.builder()
                .put(StandardAttributes.CONSUMER, a.consumer().id());
        subscription.ifPresent(s -> data.put(StandardAttributes.SUBSCRIPTION, s));
        dispatcher.event(new BrokerEvent(
                UUID.randomUUID().toString(), a.node(), type, subscription, clock.instant(), data.build()));
    }

    @Override
    public void close() {
        timer.shutdownNow();
        dispatcher.close();
    }
}
