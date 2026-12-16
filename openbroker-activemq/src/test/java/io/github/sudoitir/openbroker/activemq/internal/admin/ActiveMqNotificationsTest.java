package io.github.sudoitir.openbroker.activemq.internal.admin;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.sudoitir.openbroker.NodeId;
import io.github.sudoitir.openbroker.activemq.ActiveMqOptions;
import io.github.sudoitir.openbroker.activemq.internal.jolokia.FixtureServer;
import io.github.sudoitir.openbroker.model.ResourceId;
import io.github.sudoitir.openbroker.model.Scope;
import io.github.sudoitir.openbroker.notification.BrokerEvent;
import io.github.sudoitir.openbroker.notification.EventTypes;
import io.github.sudoitir.openbroker.notification.Gap;
import io.github.sudoitir.openbroker.notification.NotificationListener;
import io.github.sudoitir.openbroker.notification.StreamState;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.Test;

class ActiveMqNotificationsTest {

    private static final Map<String, String> FAST = Map.of(ActiveMqOptions.WATCH_INTERVAL, "PT1S");

    private static final class Recorder implements NotificationListener {
        final List<BrokerEvent> events = new CopyOnWriteArrayList<>();
        final List<Gap> gaps = new CopyOnWriteArrayList<>();

        @Override
        public void onEvent(BrokerEvent event) {
            events.add(event);
        }

        @Override
        public void onGap(Gap gap) {
            gaps.add(gap);
        }
    }

    private static void await(BooleanSupplier condition) throws InterruptedException {
        long end = System.nanoTime() + Duration.ofSeconds(10).toNanos();
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > end) {
                throw new AssertionError("Nothing happened within ten seconds");
            }
            Thread.sleep(50);
        }
    }

    private static ActiveMqNotifications notifications(Harness h) {
        return new ActiveMqNotifications(h.cluster, new ActiveMqResources(h.cluster));
    }

    @Test
    void aFirstReadIsAGapAndALaterQueueAndTopicAreCreatedEvents() throws Exception {
        try (Harness h = Harness.of(FAST, false)) {
            FakeBroker broker = h.brokers.getFirst();
            broker.queue("q1", Map.of());
            Recorder recorder = new Recorder();

            try (AutoCloseable subscription = notifications(h).subscribe(Scope.whole(), recorder)) {
                await(() -> !recorder.gaps.isEmpty());
                assertThat(recorder.gaps.getFirst().cause()).isEqualTo(Gap.Cause.STARTED);
                assertThat(recorder.events)
                        .as("the queues that were there are not announced")
                        .isEmpty();

                broker.queue("q2", Map.of());
                broker.topic("t1", Map.of());
                await(() -> recorder.events.size() >= 2);

                assertThat(recorder.events).extracting(BrokerEvent::type).containsOnly(EventTypes.RESOURCE_CREATED);
                assertThat(recorder.events)
                        .extracting(e -> e.subject().orElseThrow())
                        .contains(ResourceId.of("activemq.queue", "q2"), ResourceId.of("activemq.topic", "t1"));
            }
        }
    }

    @Test
    void aRemovedQueueIsADeletedEvent() throws Exception {
        try (Harness h = Harness.of(FAST, false)) {
            FakeBroker broker = h.brokers.getFirst();
            broker.queue("q1", Map.of());
            Recorder recorder = new Recorder();

            try (AutoCloseable subscription = notifications(h).subscribe(Scope.whole(), recorder)) {
                await(() -> !recorder.gaps.isEmpty());
                broker.remove(FakeBroker.queueName("q1"));
                await(() -> !recorder.events.isEmpty());

                assertThat(recorder.events.getFirst().type()).isEqualTo(EventTypes.RESOURCE_DELETED);
                assertThat(recorder.events.getFirst().subject()).contains(ResourceId.of("activemq.queue", "q1"));
            }
        }
    }

    @Test
    void anUnreadableNodeIsBackingOffAndItsReturnIsAGap() throws Exception {
        try (Harness h = Harness.of(FAST, false)) {
            Recorder recorder = new Recorder();
            ActiveMqNotifications notifications = notifications(h);

            try (AutoCloseable subscription = notifications.subscribe(Scope.whole(), recorder)) {
                await(() -> notifications.state().get(NodeId.of("node-1")) != null
                        && notifications.state().get(NodeId.of("node-1")).phase() == StreamState.Phase.ACTIVE);
                FakeBroker broker = h.brokers.getFirst();
                h.servers.getFirst().route(received -> new FixtureServer.Answer(500, Map.of(), ""));

                await(() -> notifications.state().get(NodeId.of("node-1")).phase() == StreamState.Phase.BACKING_OFF);
                assertThat(notifications.state().get(NodeId.of("node-1")).lastFailure())
                        .isPresent();
                int gaps = recorder.gaps.size();
                h.servers.getFirst().route(broker::handle);

                await(() -> recorder.gaps.size() > gaps);
                assertThat(recorder.gaps.getLast().cause()).isEqualTo(Gap.Cause.STARTED);
            }
        }
    }

    @Test
    void closingTheSubscriptionStopsThePolling() throws Exception {
        try (Harness h = Harness.of(FAST, false)) {
            Recorder recorder = new Recorder();
            ActiveMqNotifications notifications = notifications(h);
            AutoCloseable subscription = notifications.subscribe(Scope.whole(), recorder);
            await(() -> !recorder.gaps.isEmpty());

            subscription.close();
            int requests = h.servers.getFirst().received().size();
            Thread.sleep(2500);

            assertThat(h.servers.getFirst().received()).hasSizeLessThanOrEqualTo(requests + 3);
            assertThat(notifications.state()).isEmpty();
        }
    }

    @Test
    void closeAllStopsEverySubscriptionWhenTheConnectionCloses() throws Exception {
        try (Harness h = Harness.of(FAST, false)) {
            Recorder recorder = new Recorder();
            ActiveMqNotifications notifications = notifications(h);
            notifications.subscribe(Scope.whole(), recorder);
            await(() -> !recorder.gaps.isEmpty());

            notifications.closeAll();
            int requests = h.servers.getFirst().received().size();
            Thread.sleep(2500);

            assertThat(h.servers.getFirst().received()).hasSizeLessThanOrEqualTo(requests + 3);
            assertThat(notifications.state()).isEmpty();
        }
    }
}
