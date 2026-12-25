package io.github.sudoitir.openbroker.artemis.internal;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.sudoitir.openbroker.BrokerDrivers;
import io.github.sudoitir.openbroker.BrokerException;
import io.github.sudoitir.openbroker.ClusterConnection;
import io.github.sudoitir.openbroker.ClusterSpec;
import io.github.sudoitir.openbroker.ConnectOptions;
import io.github.sudoitir.openbroker.ConnectRequest;
import io.github.sudoitir.openbroker.CredentialSource;
import io.github.sudoitir.openbroker.Credentials;
import io.github.sudoitir.openbroker.Endpoint;
import io.github.sudoitir.openbroker.NodeId;
import io.github.sudoitir.openbroker.NodeSpec;
import io.github.sudoitir.openbroker.Plane;
import io.github.sudoitir.openbroker.Status;
import io.github.sudoitir.openbroker.artemis.ArtemisKinds;
import io.github.sudoitir.openbroker.messaging.BulkEnd;
import io.github.sudoitir.openbroker.messaging.BulkOutcome;
import io.github.sudoitir.openbroker.messaging.Count;
import io.github.sudoitir.openbroker.messaging.MessageAction;
import io.github.sudoitir.openbroker.messaging.MessageRef;
import io.github.sudoitir.openbroker.messaging.Selection;
import io.github.sudoitir.openbroker.model.ResourceId;
import io.github.sudoitir.openbroker.model.Scope;
import io.github.sudoitir.openbroker.model.Shard;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.IntStream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/**
 * By-id message actions over the Jolokia fake. A real 2.57.0 broker answers {@code retryMessage} with
 * {@code false} (status 200) for an id it no longer holds, and the batch answers one entry per id.
 */
class ArtemisMessagesTest {

    private static final Map<String, String> JSON_TYPE = Map.of("Content-Type", "application/json");
    private static final String MBEAN = "org.apache.activemq.artemis:address=\\\"q\\\",broker=\\\"primary\\\","
            + "component=addresses,queue=\\\"q\\\",routing-type=\\\"anycast\\\",subcomponent=queues";
    private static final ResourceId QUEUE = ResourceId.of(ArtemisKinds.QUEUE.value(), "q");

    private final FixtureServer server = new FixtureServer();
    private final BrokerDrivers drivers = BrokerDrivers.load();

    @AfterEach
    void stop() {
        drivers.close();
        server.close();
    }

    @Test
    void anIdTheBrokerAnswersFalseForIsListedAsNotDone() {
        BulkOutcome outcome =
                run(new MessageAction.Retry(), "[" + answer("true") + "," + answer("false") + "]", "1", "2");

        assertThat(outcome.done()).isEqualTo(1);
        assertThat(outcome.notDone()).extracting(MessageRef::position).containsExactly("2");
        assertThat(outcome.notDoneReason())
                .isEqualTo(
                        "The broker did not retry 1 of the messages: it no longer holds them, or they carry no original "
                                + "address to return to.");
    }

    @Test
    void everyIdDeclinedIsAnOutcomeNotAnException() {
        BulkOutcome outcome =
                run(new MessageAction.Delete(), "[" + answer("false") + "," + answer("false") + "]", "1", "2");

        assertThat(outcome.done()).isZero();
        assertThat(outcome.notDone()).extracting(MessageRef::position).containsExactlyInAnyOrder("1", "2");
        assertThat(outcome.notDoneReason())
                .isEqualTo("The broker did not delete 2 of the messages: it no longer holds them.");
    }

    @Test
    void aRefusalWithNoErrorTextNamesTheStatus() {
        assertThatThrownBy(() -> run(new MessageAction.DeadLetter(), "[{\"status\":500,\"error\":\"\"}]", "1"))
                .isInstanceOf(BrokerException.class)
                .hasMessageContaining("status 500");
    }

    /** Each of them may have been acted on, so none may be called not done. */
    @Test
    void idsWhoseAnswerNeverComesAreUnknown() {
        String[] ids = IntStream.rangeClosed(1, 110).mapToObj(String::valueOf).toArray(String[]::new);
        String done = "[" + String.join(",", Collections.nCopies(50, answer("true"))) + "]";
        server.json("search-broker.json")
                .respond(200, JSON_TYPE, answer("[\"" + MBEAN + "\"]"))
                .respond(200, JSON_TYPE, done);
        server.respond(500, JSON_TYPE, "");

        BulkOutcome outcome = bulk(new MessageAction.Delete(), byId(ids));

        assertThat(outcome.done()).isEqualTo(50);
        assertThat(outcome.unknown()).isEqualTo(50);
        assertThat(outcome.notDone()).hasSize(10);
        assertThat(outcome.left()).isEqualTo(Count.estimate(10));
        assertThat(outcome.end()).isNotEqualTo(BulkEnd.COMPLETE);
    }

    /** A maximum the driver ignored would move the whole queue. */
    @Test
    void aMaximumIsRefusedBeforeAnyMessageIsTouched() {
        assertThatThrownBy(() -> run(new MessageAction.Delete(), "[]", Selection.first(1)))
                .isInstanceOfSatisfying(
                        BrokerException.class, e -> assertThat(e.status()).isEqualTo(Status.UNIMPLEMENTED));
    }

    /** What the broker says of the targets before the action, with nothing against them. */
    private static List<String> asked(MessageAction action) {
        String deadLetters = "[\"" + MBEAN.replace("\\\"q\\\"", "\\\"DLQ\\\"") + "\"]";
        return switch (action) {
            case MessageAction.Retry r ->
                List.of(
                        "[" + cameFromQ(1) + "," + cameFromQ(2) + "]",
                        "{\"RingSize\":-1,\"LastValue\":false,\"PurgeOnNoConsumers\":false,\"Enabled\":true,"
                                + "\"ConsumerCount\":0,\"Filter\":null}",
                        "\"{}\"",
                        "[]");
            case MessageAction.DeadLetter d ->
                List.of(
                        "\"{\\\"deadLetterAddress\\\":\\\"DLQ\\\"}\"",
                        "[]",
                        deadLetters,
                        deadLetters,
                        "{\"RingSize\":-1,\"LastValue\":false,\"PurgeOnNoConsumers\":false,\"Enabled\":true}",
                        "\"{}\"");
            default -> List.of();
        };
    }

    private static String cameFromQ(long id) {
        return "{\"messageID\":" + id
                + ",\"StringProperties\":{\"_AMQ_ORIG_QUEUE\":\"q\",\"_AMQ_ORIG_ADDRESS\":\"q\"}}";
    }

    private static String answer(String value) {
        return "{\"status\":200,\"value\":" + value + "}";
    }

    private BulkOutcome run(MessageAction action, String batch, String... ids) {
        return run(action, batch, byId(ids));
    }

    private static Selection byId(String... ids) {
        Set<MessageRef> refs = new LinkedHashSet<>();
        for (String id : ids) {
            refs.add(new MessageRef(QUEUE, Shard.node(NodeId.of("n1")), id));
        }
        return new Selection.ById(refs);
    }

    private BulkOutcome run(MessageAction action, String batch, Selection selection) {
        server.json("search-broker.json").respond(200, JSON_TYPE, answer("[\"" + MBEAN + "\"]"));
        for (String target : asked(action)) {
            server.respond(200, JSON_TYPE, answer(target));
        }
        server.respond(200, JSON_TYPE, batch);
        return bulk(action, selection);
    }

    private BulkOutcome bulk(MessageAction action, Selection selection) {
        try (ClusterConnection cluster = drivers.connect(new ConnectRequest(
                "artemis",
                ClusterSpec.ofNodes(List.of(new NodeSpec(
                        NodeId.of("n1"),
                        List.of(Endpoint.of(
                                Plane.MANAGEMENT, "jolokia", server.endpoint().toString()))))),
                CredentialSource.of(Credentials.usernamePassword("artemis", "artemis")),
                ConnectOptions.defaults()))) {
            return cluster.messages()
                    .bulk(QUEUE, Scope.whole(), selection, action)
                    .orThrow();
        }
    }
}
