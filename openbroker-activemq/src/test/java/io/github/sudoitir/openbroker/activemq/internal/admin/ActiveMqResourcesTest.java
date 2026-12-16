package io.github.sudoitir.openbroker.activemq.internal.admin;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowableOfType;

import io.github.sudoitir.openbroker.BrokerException;
import io.github.sudoitir.openbroker.NodeId;
import io.github.sudoitir.openbroker.NodeOutcome;
import io.github.sudoitir.openbroker.Partial;
import io.github.sudoitir.openbroker.Status;
import io.github.sudoitir.openbroker.activemq.ActiveMqKinds;
import io.github.sudoitir.openbroker.model.MetricKeys;
import io.github.sudoitir.openbroker.model.Ordering;
import io.github.sudoitir.openbroker.model.ResourceClass;
import io.github.sudoitir.openbroker.model.ResourcePage;
import io.github.sudoitir.openbroker.model.ResourceQuery;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;

class ActiveMqResourcesTest {

    private static Harness harness(boolean... standby) {
        Harness h = Harness.of(standby);
        FakeBroker live = h.brokers.get(standby.length - 1);
        live.queue("orders", Map.of("QueueSize", 5, "ConsumerCount", 2));
        live.queue("audit", Map.of("QueueSize", 0));
        live.queue("zeta", Map.of("QueueSize", 1));
        live.topic("prices", Map.of("ConsumerCount", 3));
        live.topic("ActiveMQ.Advisory.Queue", Map.of());
        return h;
    }

    private static ResourceQuery queues() {
        return ResourceQuery.of(ActiveMqKinds.QUEUE);
    }

    @Test
    void aClassReadsTheKindTheDriverMapsItTo() {
        try (Harness h = harness(false)) {
            ActiveMqResources resources = new ActiveMqResources(h.cluster);

            Partial<ResourcePage> subscriptions = resources.read(ResourceQuery.of(ResourceClass.SUBSCRIPTION));
            Partial<ResourcePage> destinations = resources.read(ResourceQuery.of(ResourceClass.DESTINATION));

            assertThat(subscriptions.value().items())
                    .extracting(r -> r.id().name())
                    .containsExactly("audit", "orders", "zeta");
            assertThat(destinations.value().items())
                    .extracting(r -> r.id().name())
                    .containsExactly("prices");
            assertThat(destinations
                            .value()
                            .items()
                            .getFirst()
                            .attributes()
                            .get(MetricKeys.CONSUMER_COUNT)
                            .orElseThrow()
                            .asLong())
                    .isEqualTo(3);
        }
    }

    @Test
    void onlyTheLiveNodeListsAndTheStandbyIsReportedSkipped() {
        try (Harness h = harness(true, false)) {
            Partial<ResourcePage> page = new ActiveMqResources(h.cluster).read(queues());

            assertThat(page.value().items()).hasSize(3);
            assertThat(page.outcomes())
                    .containsEntry(NodeId.of("node-1"), NodeOutcome.SKIPPED)
                    .containsEntry(NodeId.of("node-2"), NodeOutcome.APPLIED);
            assertThat(page.value().items().getFirst().placements().getFirst().node())
                    .isEqualTo(NodeId.of("node-2"));
        }
    }

    @Test
    void aNameGlobAndAFieldSelectorNarrowTheList() {
        try (Harness h = harness(false)) {
            ActiveMqResources resources = new ActiveMqResources(h.cluster);

            Partial<ResourcePage> glob = resources.read(queues().named("o*"));
            Partial<ResourcePage> field = resources.read(queues().where(Map.of("activemq.dead_letter", "false")));
            Partial<ResourcePage> none = resources.read(queues().where(Map.of("activemq.dead_letter", "true")));

            assertThat(glob.value().items()).extracting(r -> r.id().name()).containsExactly("orders");
            assertThat(field.value().items()).hasSize(3);
            assertThat(none.value().items()).isEmpty();
        }
    }

    @Test
    void aLimitPagesInIdOrderWithAContinueToken() {
        try (Harness h = harness(false)) {
            ActiveMqResources resources = new ActiveMqResources(h.cluster);

            ResourcePage first = resources.read(queues().limit(2)).value();
            ResourcePage second = resources
                    .read(queues().limit(2).continueFrom(first.continueToken().orElseThrow()))
                    .value();

            assertThat(first.items()).extracting(r -> r.id().name()).containsExactly("audit", "orders");
            assertThat(second.items()).extracting(r -> r.id().name()).containsExactly("zeta");
            assertThat(second.continueToken()).isEmpty();
        }
    }

    @Test
    void severalQueriesShareOneChoiceOfTheLiveNode() {
        try (Harness h = harness(false)) {
            Partial<List<ResourcePage>> pages =
                    new ActiveMqResources(h.cluster).read(List.of(queues(), ResourceQuery.of(ActiveMqKinds.TOPIC)));

            assertThat(pages.value()).hasSize(2);
            long slaveReads = h.servers.getFirst().received().stream()
                    .filter(r -> r.body().contains("\"Slave\""))
                    .count();
            assertThat(slaveReads).isEqualTo(1);
        }
    }

    @Test
    void whenManagementCannotAnswerTheNodeFailsAndTheListIsEmpty() {
        try (Harness h = harness(false)) {
            h.servers.getFirst().close();

            Partial<ResourcePage> page = new ActiveMqResources(h.cluster).read(queues());

            assertThat(page.value().items()).isEmpty();
            assertThat(page.failures()).containsKey(NodeId.of("node-1"));
            assertThat(page.isComplete()).isFalse();
        }
    }

    @Test
    void anOrderingAndAnUnheldClassAreRefused() {
        try (Harness h = harness(false)) {
            ActiveMqResources resources = new ActiveMqResources(h.cluster);

            BrokerException ordered = catchThrowableOfType(
                    BrokerException.class, () -> resources.read(queues().orderBy(List.of(Ordering.asc("name")))));
            BrokerException route = catchThrowableOfType(
                    BrokerException.class, () -> resources.read(ResourceQuery.of(ResourceClass.ROUTE)));

            assertThat(ordered.status()).isEqualTo(Status.INVALID_ARGUMENT);
            assertThat(route.status()).isEqualTo(Status.UNIMPLEMENTED);
        }
    }

    @Test
    void theKindsAreTheOnesTheDriverDeclares() {
        try (Harness h = harness(false)) {
            assertThat(new ActiveMqResources(h.cluster).kinds())
                    .extracting(k -> k.id())
                    .containsExactlyInAnyOrder(
                            ActiveMqKinds.QUEUE,
                            ActiveMqKinds.TOPIC,
                            ActiveMqKinds.DURABLE_SUBSCRIPTION,
                            ActiveMqKinds.CONNECTION,
                            ActiveMqKinds.CONSUMER,
                            ActiveMqKinds.PRODUCER);
            assertThat(Set.copyOf(new ActiveMqResources(h.cluster).kinds())).hasSize(6);
        }
    }
}
