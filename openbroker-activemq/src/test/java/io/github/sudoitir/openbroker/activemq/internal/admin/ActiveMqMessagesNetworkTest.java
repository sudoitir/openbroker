package io.github.sudoitir.openbroker.activemq.internal.admin;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowableOfType;

import io.github.sudoitir.openbroker.BrokerException;
import io.github.sudoitir.openbroker.Dispatch;
import io.github.sudoitir.openbroker.NodeId;
import io.github.sudoitir.openbroker.Partial;
import io.github.sudoitir.openbroker.Status;
import io.github.sudoitir.openbroker.activemq.internal.messaging.ActiveMqMessages;
import io.github.sudoitir.openbroker.messaging.BrowseRequest;
import io.github.sudoitir.openbroker.messaging.BulkOutcome;
import io.github.sudoitir.openbroker.messaging.MessageAction;
import io.github.sudoitir.openbroker.messaging.MessageRef;
import io.github.sudoitir.openbroker.messaging.Position;
import io.github.sudoitir.openbroker.messaging.Selection;
import io.github.sudoitir.openbroker.model.ResourceId;
import io.github.sudoitir.openbroker.model.Scope;
import io.github.sudoitir.openbroker.model.Shard;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import org.junit.jupiter.api.Test;

/** What a cluster of several brokers asks of the messages facet, none of which reaches a broker's OpenWire port. */
class ActiveMqMessagesNetworkTest {

    private static final ResourceId Q1 = ResourceId.of("activemq.queue", "q1");

    private static MessageRef ref(String node, String id) {
        return new MessageRef(Q1, Shard.node(NodeId.of(node)), id);
    }

    private static ActiveMqMessages messages(Harness h) {
        return new ActiveMqMessages(h.context, new ActiveMqAdmin(h.cluster));
    }

    private static void assertRefused(Throwable thrown, String message) {
        assertThat(thrown).isInstanceOfSatisfying(BrokerException.class, e -> {
            assertThat(e.status()).isEqualTo(Status.INVALID_ARGUMENT);
            assertThat(e.dispatch()).isEqualTo(Dispatch.NOT_SENT);
            assertThat(e.getMessage()).isEqualTo(message);
        });
    }

    @Test
    void aWholeScopeBrowseOfANetworkIsRefused() {
        try (Harness h = Harness.of(false, false);
                ActiveMqMessages messages = messages(h)) {
            BrowseRequest request = new BrowseRequest(new Position.Earliest(), 10, Optional.empty(), 1024);

            Throwable thrown =
                    catchThrowableOfType(BrokerException.class, () -> messages.browse(Q1, Scope.whole(), request));

            assertRefused(thrown, "Browse reads one broker; scope it to one node instance.");
        }
    }

    @Test
    void aWholeScopeMessageActionOfANetworkIsRefusedUnlessTheRefsNameOneBroker() {
        try (Harness h = Harness.of(false, false);
                ActiveMqMessages messages = messages(h)) {
            h.brokers.get(0).queue("q1", Map.of());
            h.brokers.get(1).queue("q1", Map.of());
            h.brokers.get(1).operation("removeMessage", a -> true);

            Throwable all = catchThrowableOfType(
                    BrokerException.class,
                    () -> messages.bulk(
                            Q1, Scope.whole(), new Selection.All(Optional.empty()), new MessageAction.Delete()));
            Throwable split = catchThrowableOfType(
                    BrokerException.class,
                    () -> messages.bulk(
                            Q1,
                            Scope.whole(),
                            new Selection.ById(Set.of(ref("node-1", "ID:a"), ref("node-2", "ID:b"))),
                            new MessageAction.Delete()));
            Partial<BulkOutcome> one = messages.bulk(
                    Q1, Scope.whole(), new Selection.ById(Set.of(ref("node-2", "ID:b"))), new MessageAction.Delete());

            String text = "This cluster is a network of 2 brokers; scope message actions to one node.";
            assertRefused(all, text);
            assertRefused(split, text);
            assertThat(one.value().done()).isEqualTo(1);
            assertThat(h.brokers.get(0).calls()).isEmpty();
            assertThat(h.brokers.get(1).calls()).hasSize(1);
        }
    }

    @Test
    void aNodeScopedActionRunsOnThatNodesBroker() {
        try (Harness h = Harness.of(false, false);
                ActiveMqMessages messages = messages(h)) {
            h.brokers.get(0).queue("q1", Map.of());
            h.brokers.get(1).queue("q1", Map.of());
            h.brokers.get(0).operation("removeMatchingMessages", a -> 7L);

            Partial<BulkOutcome> outcome = messages.bulk(
                    Q1,
                    Scope.node(NodeId.of("node-1")),
                    new Selection.All(Optional.empty()),
                    new MessageAction.Delete());

            assertThat(outcome.value().done()).isEqualTo(7);
            assertThat(h.brokers.get(1).calls()).isEmpty();
        }
    }
}
