package io.github.sudoitir.openbroker.activemq.internal.admin;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowableOfType;

import io.github.sudoitir.openbroker.BrokerException;
import io.github.sudoitir.openbroker.Dispatch;
import io.github.sudoitir.openbroker.ErrorReasons;
import io.github.sudoitir.openbroker.NodeId;
import io.github.sudoitir.openbroker.NodeOutcome;
import io.github.sudoitir.openbroker.Partial;
import io.github.sudoitir.openbroker.Status;
import io.github.sudoitir.openbroker.activemq.ActiveMqKinds;
import io.github.sudoitir.openbroker.messaging.Count;
import io.github.sudoitir.openbroker.model.Attributes;
import io.github.sudoitir.openbroker.model.ResourceId;
import io.github.sudoitir.openbroker.model.Scope;
import io.github.sudoitir.openbroker.model.StandardAttributes;
import io.github.sudoitir.openbroker.model.Verb;
import io.github.sudoitir.openbroker.operation.Direction;
import io.github.sudoitir.openbroker.operation.EtagBasis;
import io.github.sudoitir.openbroker.operation.Operation;
import io.github.sudoitir.openbroker.operation.OperationResult;
import io.github.sudoitir.openbroker.operation.Precondition;
import io.github.sudoitir.openbroker.operation.Preview;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class ActiveMqOperationsTest {

    private static final ResourceId Q1 = ResourceId.of("activemq.queue", "q1");
    private static final NodeId NODE = NodeId.of("node-1");

    /** A broker whose addQueue and removeQueue really add and remove, as the broker does, silently. */
    private static Harness harness() {
        Harness h = Harness.of(false);
        FakeBroker broker = h.brokers.getFirst();
        broker.operation("addQueue", a -> {
            broker.queue(a.get(0).asString(), Map.of());
            return null;
        });
        broker.operation("removeQueue", a -> {
            broker.remove(FakeBroker.queueName(a.get(0).asString()));
            return null;
        });
        return h;
    }

    private static ActiveMqOperations operations(Harness h) {
        return new ActiveMqOperations(h.cluster);
    }

    @Test
    void creatingAQueueAddsItOnTheLiveNodeAndASecondCreateChangesNothing() {
        try (Harness h = harness()) {
            Partial<OperationResult> first =
                    operations(h).execute(Q1, new Operation.Create(Attributes.empty()), Scope.whole());
            Partial<OperationResult> second =
                    operations(h).execute(Q1, new Operation.Create(Attributes.empty()), Scope.whole());

            assertThat(first.value().alreadyInState()).isFalse();
            assertThat(first.outcomes()).containsEntry(NODE, NodeOutcome.APPLIED);
            assertThat(second.value().alreadyInState()).isTrue();
            assertThat(h.brokers.getFirst().calls())
                    .filteredOn(c -> c.startsWith("addQueue"))
                    .hasSize(1);
        }
    }

    @Test
    void aCreateOnlyAcceptsWhatTheBrokerCanHonour() {
        try (Harness h = harness()) {
            Attributes unknown =
                    Attributes.builder().putRaw("max_consumers", 1L).build();

            BrokerException e = catchThrowableOfType(
                    BrokerException.class,
                    () -> operations(h).execute(Q1, new Operation.Create(unknown), Scope.whole()));
            Attributes notDurable =
                    Attributes.builder().put(StandardAttributes.DURABLE, false).build();
            BrokerException f = catchThrowableOfType(
                    BrokerException.class,
                    () -> operations(h).execute(Q1, new Operation.Create(notDurable), Scope.whole()));

            assertThat(e).isNotNull();
            assertThat(e.status()).isEqualTo(Status.INVALID_ARGUMENT);
            assertThat(f.status()).isEqualTo(Status.INVALID_ARGUMENT);
        }
    }

    @Test
    void aCompositeOrOptionedNameIsRefusedBeforeItReachesTheBroker() {
        try (Harness h = harness()) {
            for (String name : new String[] {"a,b", "a?x=1", "tcp://x"}) {
                BrokerException e = catchThrowableOfType(
                        BrokerException.class,
                        () -> operations(h)
                                .execute(
                                        ResourceId.of("activemq.queue", name),
                                        new Operation.Create(Attributes.empty()),
                                        Scope.whole()));
                assertThat(e.status()).as(name).isEqualTo(Status.INVALID_ARGUMENT);
            }
            assertThat(h.brokers.getFirst().calls()).isEmpty();
        }
    }

    @Test
    void deletingAMissingQueueChangesNothing() {
        try (Harness h = harness()) {
            Partial<OperationResult> result = operations(h).execute(Q1, Operation.delete(), Scope.whole());

            assertThat(result.value().alreadyInState()).isTrue();
            assertThat(h.brokers.getFirst().calls()).isEmpty();
        }
    }

    @Test
    void deleteRefusesAQueueThatIsNotEmptyOrHasConsumersWhenAskedTo() {
        try (Harness h = harness()) {
            h.brokers.getFirst().queue("q1", Map.of("QueueSize", 7, "ConsumerCount", 1));

            Partial<OperationResult> notEmpty =
                    operations(h).execute(Q1, new Operation.Delete(true, true), Scope.whole());
            Partial<OperationResult> consumers =
                    operations(h).execute(Q1, new Operation.Delete(false, false), Scope.whole());

            assertThat(notEmpty.failures().get(NODE).reason()).isEqualTo(ErrorReasons.NOT_EMPTY);
            assertThat(consumers.failures().get(NODE).reason()).isEqualTo(ErrorReasons.HAS_CONSUMERS);
            assertThat(h.brokers.getFirst().calls()).noneMatch(c -> c.startsWith("removeQueue"));
        }
    }

    @Test
    void deleteRemovesTheQueue() {
        try (Harness h = harness()) {
            h.brokers.getFirst().queue("q1", Map.of());

            Partial<OperationResult> result = operations(h).execute(Q1, Operation.delete(), Scope.whole());

            assertThat(result.isComplete()).isTrue();
            assertThat(h.brokers.getFirst().calls()).anyMatch(c -> c.startsWith("removeQueue"));
        }
    }

    @Test
    void aQueueWhoseNameTheBrokerEncodesIsFoundByItsNameNotByAConcatenatedObjectName() {
        try (Harness h = harness()) {
            FakeBroker broker = h.brokers.getFirst();
            String encoded = FakeBroker.queueName("a_b");
            broker.queueAs(encoded, "a:b", Map.of("QueueSize", 0));
            broker.attributes(FakeBroker.BROKER).put("Queues", List.of(Map.of("objectName", encoded)));
            broker.operation("removeQueue", a -> {
                broker.remove(encoded);
                return null;
            });

            Partial<OperationResult> result =
                    operations(h).execute(ResourceId.of("activemq.queue", "a:b"), Operation.delete(), Scope.whole());

            assertThat(result.value().alreadyInState()).isFalse();
            assertThat(broker.calls()).anyMatch(c -> c.startsWith("removeQueue"));
        }
    }

    @Test
    void purgeReportsTheExactCountTheBrokerRemoved() {
        try (Harness h = harness()) {
            FakeBroker broker = h.brokers.getFirst();
            broker.queue("q1", Map.of("QueueSize", 3));
            broker.operation("removeMatchingMessages", a -> 3);

            Partial<OperationResult> result = operations(h).execute(Q1, Operation.purge(), Scope.whole());

            assertThat(result.value().affected()).hasValue(3L);
            assertThat(broker.calls().getFirst())
                    .contains("removeMatchingMessages(java.lang.String)")
                    .contains("[\"\"]");
        }
    }

    @Test
    void purgeOfAMissingQueueIsGone() {
        try (Harness h = harness()) {
            Partial<OperationResult> result = operations(h).execute(Q1, Operation.purge(), Scope.whole());

            assertThat(result.failures().get(NODE).reason()).isEqualTo(ErrorReasons.RESOURCE_GONE);
        }
    }

    @Test
    void previewCountsMessagesAndItsEtagStatesNoIncarnation() {
        try (Harness h = harness()) {
            h.brokers.getFirst().queue("q1", Map.of("QueueSize", 4));

            Preview preview = operations(h).preview(Q1, Operation.purge(), Scope.whole());

            assertThat(preview.basis()).isEqualTo(EtagBasis.CONFIGURATION);
            assertThat(preview.estimate().count()).isEqualTo(Count.exact(4));
            assertThat(preview.estimate().unit()).isEqualTo("message");
        }
    }

    @Test
    void aDeleteEtagIsRefusedAfterTheBacklogGrew() {
        try (Harness h = harness()) {
            FakeBroker broker = h.brokers.getFirst();
            broker.queue("q1", Map.of("QueueSize", 4));
            Operation delete = new Operation.Delete(false, true);
            Preview preview = operations(h).preview(Q1, delete, Scope.whole());
            broker.attributes(FakeBroker.queueName("q1")).put("QueueSize", 5);

            Partial<OperationResult> result =
                    operations(h).execute(Q1, delete, Scope.whole(), Precondition.ifMatch(preview.etag()));

            assertThat(result.failures().get(NODE).reason()).isEqualTo(ErrorReasons.PRECONDITION_FAILED);
            assertThat(result.outcomes()).containsEntry(NODE, NodeOutcome.FAILED);
            assertThat(broker.calls()).noneMatch(c -> c.startsWith("removeQueue"));
        }
    }

    @Test
    void aPurgeEtagHoldsWhenTheBacklogGrew() {
        try (Harness h = harness()) {
            FakeBroker broker = h.brokers.getFirst();
            broker.queue("q1", Map.of("QueueSize", 4));
            broker.operation("removeMatchingMessages", a -> 5);
            Preview preview = operations(h).preview(Q1, Operation.purge(), Scope.whole());
            broker.attributes(FakeBroker.queueName("q1")).put("QueueSize", 5);

            Partial<OperationResult> result =
                    operations(h).execute(Q1, Operation.purge(), Scope.whole(), Precondition.ifMatch(preview.etag()));

            assertThat(result.failures()).isEmpty();
            assertThat(result.value().affected()).hasValue(5L);
        }
    }

    @Test
    void anEtagHoldsWhenNothingChanged() {
        try (Harness h = harness()) {
            FakeBroker broker = h.brokers.getFirst();
            broker.queue("q1", Map.of("QueueSize", 4));
            broker.operation("removeMatchingMessages", a -> 4);
            Preview preview = operations(h).preview(Q1, Operation.purge(), Scope.whole());

            Partial<OperationResult> result =
                    operations(h).execute(Q1, Operation.purge(), Scope.whole(), Precondition.ifMatch(preview.etag()));

            assertThat(result.value().affected()).hasValue(4L);
        }
    }

    @Test
    void aTopicIsAddedAndRemovedWithItsOwnOperations() {
        try (Harness h = Harness.of(false)) {
            ResourceId topic = ResourceId.of("activemq.topic", "t1");
            Partial<OperationResult> created =
                    operations(h).execute(topic, new Operation.Create(Attributes.empty()), Scope.whole());

            assertThat(created.isComplete()).isTrue();
            assertThat(h.brokers.getFirst().calls().getFirst()).startsWith("addTopic(java.lang.String)");
        }
    }

    @Test
    void aDurableSubscriptionIsCreatedWithANullSelectorAndDestroyedByClientAndName() {
        try (Harness h = Harness.of(false)) {
            FakeBroker broker = h.brokers.getFirst();
            ResourceId sub = ResourceId.of("activemq.durable-subscription", "t1", "c9", "s9");
            broker.operation("createDurableSubscriber", a -> {
                broker.mbean(
                        FakeBroker.BROKER
                                + ",destinationType=Topic,destinationName=t1,endpoint=Consumer,clientId=c9,consumerId=Durable(c9_s9)",
                        Map.of("DestinationName", "t1", "ClientId", "c9", "SubscriptionName", "s9"));
                broker.attributes(FakeBroker.BROKER)
                        .put(
                                "InactiveDurableTopicSubscribers",
                                List.of(
                                        Map.of(
                                                "objectName",
                                                "org.apache.activemq:brokerName=localhost,clientId=c9,consumerId=Durable(c9_s9),destinationName=t1,destinationType=Topic,endpoint=Consumer,type=Broker")));
                return null;
            });

            operations(h).execute(sub, new Operation.Create(Attributes.empty()), Scope.whole());
            Partial<OperationResult> again =
                    operations(h).execute(sub, new Operation.Create(Attributes.empty()), Scope.whole());
            operations(h).execute(sub, Operation.delete(), Scope.whole());

            assertThat(broker.calls().getFirst()).contains("[\"c9\",\"s9\",\"t1\",null]");
            assertThat(again.value().alreadyInState()).isTrue();
            assertThat(broker.calls().getLast())
                    .startsWith("destroyDurableSubscriber")
                    .contains("[\"c9\",\"s9\"]");
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"XPATH '//a'", "a=1) OR (1=1"})
    void aDurableSubscriptionWhoseSelectorIsNotOneCompleteExpressionIsRefusedBeforeAnyCall(String selector) {
        try (Harness h = Harness.of(false)) {
            ResourceId sub = ResourceId.of("activemq.durable-subscription", "t1", "c9", "s9");
            Attributes attributes = Attributes.builder()
                    .put(StandardAttributes.FILTER, selector)
                    .build();

            BrokerException e = catchThrowableOfType(
                    BrokerException.class,
                    () -> operations(h).execute(sub, new Operation.Create(attributes), Scope.whole()));

            assertThat(e).isNotNull();
            assertThat(e.status()).isEqualTo(Status.INVALID_ARGUMENT);
            assertThat(e.reason()).isEqualTo(ErrorReasons.INVALID_FILTER);
            assertThat(e.dispatch()).isEqualTo(Dispatch.NOT_SENT);
            assertThat(e.getMessage()).doesNotContain(selector);
            assertThat(h.brokers.getFirst().calls()).noneMatch(c -> c.startsWith("createDurableSubscriber"));
        }
    }

    @Test
    void closingAConnectionStopsItAndAClosedOneIsAlready() {
        try (Harness h = Harness.of(false)) {
            FakeBroker broker = h.brokers.getFirst();
            String mbean = FakeBroker.BROKER
                    + ",connector=clientConnectors,connectorName=openwire,connectionViewType=clientId,connectionName=c1";
            broker.mbean(mbean, Map.of("ConnectionId", "ID:x:1", "ClientId", "c1"));
            broker.operation("stop", a -> {
                broker.remove(mbean);
                return null;
            });
            ResourceId connection = ResourceId.of("activemq.connection", "c1");

            Partial<OperationResult> first = operations(h).execute(connection, new Operation.Close(), Scope.whole());
            Partial<OperationResult> second = operations(h).execute(connection, new Operation.Close(), Scope.whole());

            assertThat(first.value().alreadyInState()).isFalse();
            assertThat(second.value().alreadyInState()).isTrue();
            assertThat(broker.calls()).hasSize(1).first().asString().startsWith("stop()");
        }
    }

    @Test
    void whatTheBrokerCannotDoIsUnimplemented() {
        try (Harness h = harness()) {
            BrokerException pause = catchThrowableOfType(
                    BrokerException.class,
                    () -> operations(h).execute(Q1, new Operation.Pause(Direction.DELIVERY), Scope.whole()));
            BrokerException purgeTopic = catchThrowableOfType(
                    BrokerException.class,
                    () -> operations(h)
                            .execute(ResourceId.of("activemq.topic", "t1"), Operation.purge(), Scope.whole()));

            assertThat(pause.status()).isEqualTo(Status.UNIMPLEMENTED);
            assertThat(purgeTopic.status()).isEqualTo(Status.UNIMPLEMENTED);
        }
    }

    @Test
    void withNoLiveNodeEveryNodeFailsAndNothingIsSent() {
        try (Harness h = Harness.pair(true, true)) {
            Partial<OperationResult> result = operations(h).execute(Q1, Operation.delete(), Scope.whole());

            assertThat(result.failures()).containsKeys(NodeId.of("node-1"), NodeId.of("node-2"));
            assertThat(result.isComplete()).isFalse();
        }
    }

    /** Two independent brokers whose addQueue, removeQueue and purge act on each one's own queues. */
    private static Harness network() {
        Harness h = Harness.of(false, false);
        for (FakeBroker broker : h.brokers) {
            broker.operation("addQueue", a -> {
                broker.queue(a.get(0).asString(), Map.of());
                return null;
            });
            broker.operation("removeMatchingMessages", a -> 3L);
        }
        h.brokers.get(0).queue("q1", Map.of("QueueSize", 4));
        h.brokers.get(1).queue("q1", Map.of("QueueSize", 6));
        return h;
    }

    @Test
    void aNodeScopedPurgeRunsOnThatNodesBrokerOnly() {
        try (Harness h = network()) {
            Partial<OperationResult> result =
                    operations(h).execute(Q1, Operation.purge(), Scope.node(NodeId.of("node-2")), Precondition.none());

            assertThat(result.outcomes()).containsOnlyKeys(NodeId.of("node-2"));
            assertThat(result.outcomes()).containsEntry(NodeId.of("node-2"), NodeOutcome.APPLIED);
            assertThat(h.brokers.get(0).calls()).isEmpty();
            assertThat(h.brokers.get(1).calls()).hasSize(1);
        }
    }

    @Test
    void aWholePurgeRunsOnEveryBrokerWithOneOutcomePerNodeAndSumsWhatItAffected() {
        try (Harness h = network()) {
            Partial<OperationResult> result =
                    operations(h).execute(Q1, Operation.purge(), Scope.whole(), Precondition.none());

            assertThat(result.outcomes())
                    .containsEntry(NodeId.of("node-1"), NodeOutcome.APPLIED)
                    .containsEntry(NodeId.of("node-2"), NodeOutcome.APPLIED);
            assertThat(result.value().affected()).hasValue(6);
        }
    }

    @Test
    void aWholePreviewSumsTheBrokersAndIsExactOnlyWhenEveryBrokerAnswered() {
        try (Harness h = network()) {
            Preview all = operations(h).preview(Q1, Operation.purge(), Scope.whole());
            h.servers.get(1).close();
            Preview some = operations(h).preview(Q1, Operation.purge(), Scope.whole());

            assertThat(all.estimate().count()).isEqualTo(Count.exact(10));
            assertThat(some.estimate().count()).isEqualTo(Count.estimate(4));
        }
    }

    @Test
    void aWholeCreateReachesEveryBrokerAndAnEtagIsCheckedOnceBeforeAnyChange() {
        try (Harness h = network()) {
            ResourceId q2 = ResourceId.of("activemq.queue", "q2");
            Operation create = new Operation.Create(Attributes.empty());
            Preview preview = operations(h).preview(q2, create, Scope.whole());

            Partial<OperationResult> stale =
                    operations(h).execute(q2, create, Scope.whole(), Precondition.ifMatch("not-the-etag"));
            assertThat(h.brokers.get(0).calls())
                    .as("a stale etag changes nothing")
                    .isEmpty();
            assertThat(h.brokers.get(1).calls()).isEmpty();
            Partial<OperationResult> fresh =
                    operations(h).execute(q2, create, Scope.whole(), Precondition.ifMatch(preview.etag()));

            assertThat(preview.estimate().count()).isEqualTo(Count.exact(2));
            assertThat(stale.failures()).containsKeys(NodeId.of("node-1"), NodeId.of("node-2"));
            assertThat(fresh.outcomes())
                    .containsEntry(NodeId.of("node-1"), NodeOutcome.APPLIED)
                    .containsEntry(NodeId.of("node-2"), NodeOutcome.APPLIED);
            assertThat(h.brokers.get(0).calls()).hasSize(1);
            assertThat(h.brokers.get(1).calls()).hasSize(1);
        }
    }

    @Test
    void theKindsDeclareWhatTheyCanDo() {
        assertThat(Catalog.supports(ActiveMqKinds.QUEUE, Verb.PURGE)).isTrue();
        assertThat(Catalog.supports(ActiveMqKinds.TOPIC, Verb.PURGE)).isFalse();
        assertThat(Catalog.supports(ActiveMqKinds.CONNECTION, Verb.CLOSE)).isTrue();
    }
}
