package io.github.sudoitir.openbroker.activemq.internal.admin;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowableOfType;

import io.github.sudoitir.openbroker.BrokerException;
import io.github.sudoitir.openbroker.NodeId;
import io.github.sudoitir.openbroker.Status;
import io.github.sudoitir.openbroker.access.Assessment;
import io.github.sudoitir.openbroker.activemq.internal.QueueAdmin;
import io.github.sudoitir.openbroker.activemq.internal.jolokia.FixtureServer;
import io.github.sudoitir.openbroker.activemq.internal.jolokia.JolokiaErrors;
import io.github.sudoitir.openbroker.messaging.BulkOutcome;
import io.github.sudoitir.openbroker.messaging.MessageAction;
import io.github.sudoitir.openbroker.messaging.MessageRef;
import io.github.sudoitir.openbroker.model.ResourceId;
import io.github.sudoitir.openbroker.model.Scope;
import io.github.sudoitir.openbroker.model.Shard;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;

/** The seam messaging calls: sizes, dead-letter checks and message actions by id or by selector. */
class ActiveMqAdminTest {

    private static final ResourceId Q1 = ResourceId.of("activemq.queue", "q1");
    private static final ResourceId DLQ = ResourceId.of("activemq.queue", "ActiveMQ.DLQ");
    private static final MessageAction.Move MOVE = new MessageAction.Move(ResourceId.of("activemq.queue", "q2"));

    private static MessageRef ref(String id) {
        return new MessageRef(Q1, new Shard.NodeInstance(NodeId.of("node-1")), id);
    }

    private static Harness harness() {
        Harness h = Harness.of(false);
        h.brokers.getFirst().queue("q1", Map.of("QueueSize", 42));
        return h;
    }

    @Test
    void theSizeAndTheDeadLetterFlagAreReadFromTheQueue() {
        try (Harness h = harness()) {
            h.brokers.getFirst().queue("ActiveMQ.DLQ", Map.of("DLQ", true, "QueueSize", 2));
            ActiveMqAdmin admin = new ActiveMqAdmin(h.cluster);

            assertThat(admin.queueSize(Q1, Scope.whole())).isEqualTo(42);
            assertThat(admin.isDeadLetterQueue(Q1, Scope.whole())).isFalse();
            assertThat(admin.isDeadLetterQueue(DLQ, Scope.whole())).isTrue();
        }
    }

    @Test
    void aNetworkNeedsTheScopeToNameOneBrokerAndThenActsOnThatBroker() {
        try (Harness h = Harness.of(false, false)) {
            h.brokers.get(0).queue("q1", Map.of("QueueSize", 4));
            h.brokers.get(1).queue("q1", Map.of("QueueSize", 6));
            ActiveMqAdmin admin = new ActiveMqAdmin(h.cluster);

            BrokerException whole = catchThrowableOfType(
                    BrokerException.class, () -> admin.actOnMatching(Q1, Scope.whole(), Optional.empty(), MOVE));

            assertThat(whole.status()).isEqualTo(Status.INVALID_ARGUMENT);
            assertThat(whole.getMessage())
                    .isEqualTo("This cluster is a network of 2 brokers; scope message actions to one node.");
            assertThat(admin.queueSize(Q1, Scope.node(NodeId.of("node-1")))).isEqualTo(4);
            assertThat(admin.queueSize(Q1, Scope.node(NodeId.of("node-2")))).isEqualTo(6);
        }
    }

    @Test
    void aQueueNamedActiveMqDlqIsADeadLetterQueueWhateverItsFlagSaysAndRetryIsSent() {
        try (Harness h = harness()) {
            FakeBroker broker = h.brokers.getFirst();
            broker.queue("ActiveMQ.DLQ", Map.of("DLQ", false));
            broker.queue("ActiveMQ.DLQ.Queue.orders", Map.of("DLQ", false));
            broker.queue("rd.compat.dlqtest", Map.of("DLQ", false));
            broker.operation("retryMessages", a -> 1L);
            ActiveMqAdmin admin = new ActiveMqAdmin(h.cluster);

            assertThat(admin.isDeadLetterQueue(ResourceId.of("activemq.queue", "ActiveMQ.DLQ"), Scope.whole()))
                    .isTrue();
            assertThat(admin.isDeadLetterQueue(
                            ResourceId.of("activemq.queue", "ActiveMQ.DLQ.Queue.orders"), Scope.whole()))
                    .isTrue();
            assertThat(admin.isDeadLetterQueue(ResourceId.of("activemq.queue", "rd.compat.dlqtest"), Scope.whole()))
                    .isFalse();
            assertThat(admin.actOnMatching(
                                    ResourceId.of("activemq.queue", "ActiveMQ.DLQ"),
                                    Scope.whole(),
                                    Optional.empty(),
                                    new MessageAction.Retry())
                            .done())
                    .isEqualTo(1);
            BrokerException refused = catchThrowableOfType(
                    BrokerException.class,
                    () -> admin.actOnMatching(
                            ResourceId.of("activemq.queue", "rd.compat.dlqtest"),
                            Scope.whole(),
                            Optional.empty(),
                            new MessageAction.Retry()));
            assertThat(refused.getMessage()).contains("not a dead-letter queue");
        }
    }

    @Test
    void theBrowseWindowIsReadWithTheSizeAndAbsentWhenTheBrokerDoesNotSayIt() {
        try (Harness h = harness()) {
            h.brokers.getFirst().queue("q2", Map.of("QueueSize", 7, "MaxBrowsePageSize", 400));
            ActiveMqAdmin admin = new ActiveMqAdmin(h.cluster);

            QueueAdmin.Depth known = admin.depth(ResourceId.of("activemq.queue", "q2"), Scope.whole());
            assertThat(known.size()).isEqualTo(7);
            assertThat(known.browseWindow()).hasValue(400);
            assertThat(admin.depth(Q1, Scope.whole()).browseWindow()).isEmpty();
        }
    }

    @Test
    void aBrokerThatRefusesTheBrowseWindowStillAnswersTheSize() {
        try (Harness h = harness()) {
            h.brokers.getFirst().strictAttributes().queue("q3", Map.of("QueueSize", 5));
            ActiveMqAdmin admin = new ActiveMqAdmin(h.cluster);

            QueueAdmin.Depth depth = admin.depth(ResourceId.of("activemq.queue", "q3"), Scope.whole());
            assertThat(depth.size()).isEqualTo(5);
            assertThat(depth.browseWindow()).isEmpty();
        }
    }

    @Test
    void aMissingQueueIsGoneNotZero() {
        try (Harness h = harness()) {
            BrokerException e = catchThrowableOfType(
                    BrokerException.class,
                    () -> new ActiveMqAdmin(h.cluster)
                            .queueSize(ResourceId.of("activemq.queue", "nope"), Scope.whole()));

            assertThat(e.status()).isEqualTo(Status.NOT_FOUND);
        }
    }

    @Test
    void whenManagementCannotAnswerEveryMethodFailsWithTheRemedy() {
        try (Harness h = harness()) {
            h.servers.getFirst().close();
            ActiveMqAdmin admin = new ActiveMqAdmin(h.cluster);

            BrokerException e = catchThrowableOfType(BrokerException.class, () -> admin.queueSize(Q1, Scope.whole()));

            assertThat(e.status()).isEqualTo(Status.UNAVAILABLE);
            assertThat(JolokiaErrors.remedy(e)).isPresent();
            assertThat(admin.management().status()).isEqualTo(Assessment.Status.UNAVAILABLE);
        }
    }

    @Test
    void oneExecPerIdReportsEachMessageThatWasNotActedOn() {
        try (Harness h = harness()) {
            FakeBroker broker = h.brokers.getFirst();
            broker.operation("moveMessageTo", a -> !a.get(0).asString().equals("ID:gone"));

            BulkOutcome outcome = new ActiveMqAdmin(h.cluster)
                    .actOnIds(Q1, Scope.whole(), List.of(ref("ID:a"), ref("ID:gone"), ref("ID:b")), MOVE);

            assertThat(outcome.done()).isEqualTo(2);
            assertThat(outcome.notDone()).extracting(MessageRef::position).containsExactly("ID:gone");
            assertThat(outcome.notDoneReason()).isNotBlank();
            assertThat(broker.calls())
                    .hasSize(3)
                    .allMatch(c -> c.startsWith("moveMessageTo(java.lang.String,java.lang.String)"));
            assertThat(broker.calls().getFirst()).contains("[\"ID:a\",\"q2\"]");
        }
    }

    @Test
    void idsAreSentFiftyToAPost() {
        try (Harness h = harness()) {
            FakeBroker broker = h.brokers.getFirst();
            broker.operation("removeMessage", a -> true);
            List<MessageRef> refs =
                    IntStream.range(0, 120).mapToObj(i -> ref("ID:" + i)).toList();

            BulkOutcome outcome =
                    new ActiveMqAdmin(h.cluster).actOnIds(Q1, Scope.whole(), refs, new MessageAction.Delete());

            assertThat(outcome.done()).isEqualTo(120);
            assertThat(outcome.notDone()).isEmpty();
            long posts = h.servers.getFirst().received().stream()
                    .filter(r -> r.body().contains("removeMessage"))
                    .count();
            assertThat(posts).isEqualTo(3);
        }
    }

    @Test
    void aFailureInTheMiddleKeepsWhatWasDoneAndNamesTheRest() {
        try (Harness h = harness()) {
            FakeBroker broker = h.brokers.getFirst();
            broker.operation("removeMessage", a -> true);
            List<MessageRef> refs =
                    IntStream.range(0, 100).mapToObj(i -> ref("ID:" + i)).toList();
            // The first POST is answered by the fake broker; the server then goes away.
            h.servers.getFirst().route(received -> {
                if (!h.servers.getFirst().received().isEmpty()
                        && h.servers.getFirst().received().stream()
                                        .filter(r -> r.body().contains("removeMessage"))
                                        .count()
                                > 1) {
                    return new FixtureServer.Answer(500, Map.of(), "");
                }
                return broker.handle(received);
            });

            BulkOutcome outcome =
                    new ActiveMqAdmin(h.cluster).actOnIds(Q1, Scope.whole(), refs, new MessageAction.Delete());

            assertThat(outcome.done()).isEqualTo(50);
            assertThat(outcome.notDone()).hasSize(50);
            assertThat(outcome.notDoneReason()).isNotBlank();
        }
    }

    @Test
    void retryOnAQueueThatIsNotADeadLetterQueueIsAFailedPrecondition() {
        try (Harness h = harness()) {
            FakeBroker broker = h.brokers.getFirst();
            BrokerException byId = catchThrowableOfType(
                    BrokerException.class,
                    () -> new ActiveMqAdmin(h.cluster)
                            .actOnIds(Q1, Scope.whole(), List.of(ref("ID:a")), new MessageAction.Retry()));
            BrokerException all = catchThrowableOfType(
                    BrokerException.class,
                    () -> new ActiveMqAdmin(h.cluster)
                            .actOnMatching(Q1, Scope.whole(), Optional.empty(), new MessageAction.Retry()));

            assertThat(byId.status()).isEqualTo(Status.FAILED_PRECONDITION);
            assertThat(all.status()).isEqualTo(Status.FAILED_PRECONDITION);
            assertThat(broker.calls()).isEmpty();
        }
    }

    @Test
    void retryOnADeadLetterQueueRetriesAllOfIt() {
        try (Harness h = harness()) {
            FakeBroker broker = h.brokers.getFirst();
            broker.queue("ActiveMQ.DLQ", Map.of("DLQ", true));
            broker.operation("retryMessages", a -> 7);

            BulkOutcome outcome = new ActiveMqAdmin(h.cluster)
                    .actOnMatching(DLQ, Scope.whole(), Optional.empty(), new MessageAction.Retry());

            assertThat(outcome.done()).isEqualTo(7);
        }
    }

    @Test
    void retryByFilterIsUnimplementedBecauseTheBrokerRetriesAWholeDeadLetterQueue() {
        try (Harness h = harness()) {
            h.brokers.getFirst().queue("ActiveMQ.DLQ", Map.of("DLQ", true));

            BrokerException e = catchThrowableOfType(
                    BrokerException.class,
                    () -> new ActiveMqAdmin(h.cluster)
                            .actOnMatching(DLQ, Scope.whole(), Optional.of("a = 1"), new MessageAction.Retry()));

            assertThat(e.status()).isEqualTo(Status.UNIMPLEMENTED);
        }
    }

    @Test
    void aSelectorIsPassedToTheMatchingOperationAndTheCountIsExact() {
        try (Harness h = harness()) {
            FakeBroker broker = h.brokers.getFirst();
            broker.operation("moveMatchingMessagesTo", a -> 5);
            broker.operation("removeMatchingMessages", a -> 9);

            BulkOutcome moved =
                    new ActiveMqAdmin(h.cluster).actOnMatching(Q1, Scope.whole(), Optional.of("a = 1"), MOVE);
            BulkOutcome removed = new ActiveMqAdmin(h.cluster)
                    .actOnMatching(Q1, Scope.whole(), Optional.empty(), new MessageAction.Delete());

            assertThat(moved.done()).isEqualTo(5);
            assertThat(removed.done()).isEqualTo(9);
            assertThat(broker.calls().get(0)).contains("[\"a = 1\",\"q2\"]");
            assertThat(broker.calls().get(1)).contains("[\"\"]");
        }
    }

    @Test
    void aBadSelectorTheBrokerRefusesIsAnInvalidFilter() {
        try (Harness h = harness()) {
            h.brokers.getFirst().operation("removeMatchingMessages", a -> {
                throw new FakeBroker.Refusal("jakarta.jms.InvalidSelectorException", "foo = = bar");
            });

            BrokerException e = catchThrowableOfType(
                    BrokerException.class,
                    () -> new ActiveMqAdmin(h.cluster)
                            .actOnMatching(Q1, Scope.whole(), Optional.of("foo = = bar"), new MessageAction.Delete()));

            assertThat(e.status()).isEqualTo(Status.INVALID_ARGUMENT);
        }
    }

    @Test
    void aTargetNamedAsACompositeIsRefusedBeforeItIsSent() {
        try (Harness h = harness()) {
            MessageAction evil = new MessageAction.Move(ResourceId.of("activemq.queue", "q2,q3"));

            BrokerException e = catchThrowableOfType(
                    BrokerException.class,
                    () -> new ActiveMqAdmin(h.cluster).actOnIds(Q1, Scope.whole(), List.of(ref("ID:a")), evil));

            assertThat(e.status()).isEqualTo(Status.INVALID_ARGUMENT);
            assertThat(h.brokers.getFirst().calls()).isEmpty();
        }
    }

    @Test
    void deadLetteringByHandIsUnimplemented() {
        try (Harness h = harness()) {
            BrokerException e = catchThrowableOfType(
                    BrokerException.class,
                    () -> new ActiveMqAdmin(h.cluster)
                            .actOnIds(Q1, Scope.whole(), List.of(ref("ID:a")), new MessageAction.DeadLetter()));

            assertThat(e.status()).isEqualTo(Status.UNIMPLEMENTED);
        }
    }
}
