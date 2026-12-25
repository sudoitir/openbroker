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
import io.github.sudoitir.openbroker.Dispatch;
import io.github.sudoitir.openbroker.Endpoint;
import io.github.sudoitir.openbroker.ErrorReasons;
import io.github.sudoitir.openbroker.NodeId;
import io.github.sudoitir.openbroker.NodeSpec;
import io.github.sudoitir.openbroker.Plane;
import io.github.sudoitir.openbroker.Status;
import io.github.sudoitir.openbroker.artemis.ArtemisKinds;
import io.github.sudoitir.openbroker.messaging.BulkEnd;
import io.github.sudoitir.openbroker.messaging.BulkOutcome;
import io.github.sudoitir.openbroker.messaging.Count;
import io.github.sudoitir.openbroker.messaging.MessageAction;
import io.github.sudoitir.openbroker.messaging.MessageFilter;
import io.github.sudoitir.openbroker.messaging.Selection;
import io.github.sudoitir.openbroker.model.ResourceId;
import io.github.sudoitir.openbroker.model.Scope;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;

/** The ends of a move with a maximum that a healthy broker does not show, over the Jolokia fake. */
class FirstMoveTest {

    private static final Map<String, String> JSON_TYPE = Map.of("Content-Type", "application/json");
    private static final ResourceId SOURCE = ResourceId.of(ArtemisKinds.QUEUE.value(), "q");
    private static final ResourceId TARGET = ResourceId.of(ArtemisKinds.QUEUE.value(), "t");

    private final FixtureServer server = new FixtureServer();
    private final BrokerDrivers drivers = BrokerDrivers.load();

    @AfterEach
    void stop() {
        drivers.close();
        server.close();
    }

    @Test
    void anAnswerThatNeverComesLeavesItsMessagesUnknown() {
        ready(60)
                .answer(rows(50))
                .answer(moved(50, "true"))
                .answer(rowsFrom(500, 10))
                .respond(500, JSON_TYPE, "");

        BulkOutcome outcome = move(60);

        assertThat(outcome.done()).isEqualTo(50);
        assertThat(outcome.unknown()).isEqualTo(10);
        assertThat(outcome.left()).isEqualTo(Count.estimate(0));
        assertThat(outcome.end()).isNotEqualTo(BulkEnd.COMPLETE);
        assertThat(outcome.notDoneReason()).isNotEmpty();
        assertThat(outcome.mayRepeat()).isFalse();
    }

    @Test
    void aTargetDeletedHalfwayEndsTheMove() {
        ready(60)
                .answer(rows(50))
                .answer(moved(50, "true"))
                .answer(rowsFrom(500, 10))
                .answer(entries(10, "{\"status\":500,\"error\":\"AMQ229017: Queue t does not exist\"}"));

        BulkOutcome outcome = move(60);

        assertThat(outcome.done()).isEqualTo(50);
        assertThat(outcome.unknown()).isZero();
        assertThat(outcome.left()).isEqualTo(Count.estimate(10));
        assertThat(outcome.end()).isEqualTo(BulkEnd.TARGET_GONE);
    }

    /** A non-destructive queue whose messages are paged lists what it was moved from. */
    @Test
    void aMessageThatIsStillListedAfterItsMoveMayRepeat() {
        ready(60).answer(rows(50)).answer(moved(50, "true")).answer(rows(10));

        BulkOutcome outcome = move(60);

        assertThat(outcome.done()).isEqualTo(50);
        assertThat(outcome.mayRepeat()).isTrue();
        assertThat(outcome.end()).isEqualTo(BulkEnd.PARTIAL);
    }

    @Test
    void messagesTheBrokerKeepsDecliningEndTheMoveAndAreNamed() {
        ready(5);
        for (int i = 0; i < 3; i++) {
            answer(rows(2)).answer(moved(2, "false"));
        }

        BulkOutcome outcome = move(2);

        assertThat(outcome.done()).isZero();
        assertThat(outcome.end()).isEqualTo(BulkEnd.PARTIAL);
        assertThat(outcome.notDone()).hasSize(2);
        assertThat(outcome.left()).isEqualTo(Count.estimate(2));
    }

    /** To count what matches, the broker reads the whole queue. */
    @Test
    void whatMatchesIsCountedOnlyWhenTheMoveEndsEarly() {
        ready(9).answer(rows(2)).answer(moved(2, "true")).answer("[]");
        BulkOutcome all = move(matching(3));
        assertThat(all.end()).isEqualTo(BulkEnd.SOURCE_EMPTY);
        assertThat(server.received()).noneMatch(request -> request.toString().contains("countMessages"));
    }

    @Test
    void whatStillMatchesIsCountedWhenTheMoveEndsEarly() {
        ready(9);
        for (int i = 0; i < 3; i++) {
            answer(rows(2)).answer(moved(2, "false"));
        }
        answer("7").answer("[]");
        BulkOutcome outcome = move(matching(2));
        assertThat(outcome.end()).isEqualTo(BulkEnd.PARTIAL);
        assertThat(outcome.left()).isEqualTo(Count.estimate(2));
    }

    /** Nothing was moved and nothing is in doubt but the first round, which the failure says itself. */
    @Test
    void aMoveWhoseFirstRoundIsNotAnsweredFailsInDoubt() {
        ready(5).answer(rows(2)).respond(500, JSON_TYPE, "");

        assertThatThrownBy(() -> move(2))
                .isInstanceOfSatisfying(
                        BrokerException.class, e -> assertThat(e.dispatch()).isEqualTo(Dispatch.IN_DOUBT));
    }

    @Test
    void aMoveThatTheTargetRefusesFromTheStartFails() {
        ready(5).answer(rows(2)).answer(entries(2, "{\"status\":500,\"error\":\"The disk is full\"}"));

        assertThatThrownBy(() -> move(2)).isInstanceOf(BrokerException.class).hasMessageContaining("The disk is full");
    }

    /** Which of the round the missing answers belong to is not known. */
    @Test
    void aRoundWithFewerAnswersThanMessagesIsUnknown() {
        ready(60)
                .answer(rows(50))
                .answer(moved(50, "true"))
                .answer(rowsFrom(500, 10))
                .answer(moved(9, "true"));

        BulkOutcome outcome = move(60);

        assertThat(outcome.done()).isEqualTo(50);
        assertThat(outcome.unknown()).isEqualTo(10);
    }

    /** One more match than the broker counted: it did not look at the whole queue. */
    @Test
    void whatStillMatchesIsNotSaidWhenTheBrokerDidNotCountAllOfIt() {
        ready(900);
        for (int i = 0; i < 3; i++) {
            answer(rows(2)).answer(moved(2, "false"));
        }
        answer("7").answer(rowsFrom(900, 1));

        assertThat(move(matching(2)).left()).isInstanceOf(Count.Unavailable.class);
    }

    @Test
    void whatStillMatchesIsNotSaidWhenTheBrokerDoesNotAnswer() {
        ready(900);
        for (int i = 0; i < 3; i++) {
            answer(rows(2)).answer(moved(2, "false"));
        }
        respond(500, JSON_TYPE, "");

        BulkOutcome outcome = move(matching(2));

        assertThat(outcome.end()).isEqualTo(BulkEnd.PARTIAL);
        assertThat(outcome.left()).isInstanceOf(Count.Unavailable.class);
    }

    @ParameterizedTest
    @CsvSource({
        "NOT_FOUND,AMQ229017,TARGET_GONE",
        "NOT_FOUND,InstanceNotFoundException,SOURCE_GONE",
        "DEADLINE_EXCEEDED,,DEADLINE",
        "CANCELLED,,CANCELLED",
        "UNAVAILABLE,,LINK_LOST",
        "INTERNAL,,PARTIAL"
    })
    void whatEndedAMoveIsSaid(Status status, String code, BulkEnd end) {
        assertThat(FirstMove.end(Errors.of(
                        status,
                        ErrorReasons.BAD_RESPONSE,
                        Dispatch.REJECTED,
                        null,
                        "",
                        code == null ? Map.of() : Map.of(Errors.NATIVE_CODE, code))))
                .isEqualTo(end);
    }

    static Stream<MessageAction> otherActions() {
        return Stream.of(
                new MessageAction.Retry(),
                new MessageAction.Delete(),
                new MessageAction.DeadLetter(),
                new MessageAction.Copy(TARGET));
    }

    @ParameterizedTest
    @MethodSource("otherActions")
    void aMaximumIsKeptForAMoveOnly(MessageAction action) {
        try (ClusterConnection cluster = connect("n1")) {
            assertThatThrownBy(() -> cluster.messages().bulk(SOURCE, Scope.whole(), Selection.first(1), action))
                    .isInstanceOfSatisfying(
                            BrokerException.class, e -> assertThat(e.status()).isEqualTo(Status.UNIMPLEMENTED));
        }
        assertThat(server.received()).isEmpty();
    }

    /** Each node has its own first messages, and a maximum for each would be more than the one asked for. */
    @Test
    void aMaximumOverTwoNodesIsRefused() {
        try (ClusterConnection cluster = connect("n1", "n2")) {
            assertThatThrownBy(() -> cluster.messages()
                            .bulk(SOURCE, Scope.whole(), Selection.first(1), new MessageAction.Move(TARGET)))
                    .isInstanceOfSatisfying(
                            BrokerException.class, e -> assertThat(e.status()).isEqualTo(Status.INVALID_ARGUMENT));
        }
        assertThat(server.received()).isEmpty();
    }

    @Test
    void aMoveToTheSameQueueIsRefused() {
        try (ClusterConnection cluster = connect("n1")) {
            assertThatThrownBy(() -> cluster.messages()
                            .bulk(SOURCE, Scope.whole(), Selection.first(1), new MessageAction.Move(SOURCE)))
                    .isInstanceOfSatisfying(
                            BrokerException.class, e -> assertThat(e.status()).isEqualTo(Status.INVALID_ARGUMENT));
        }
        assertThat(server.received()).isEmpty();
    }

    /** What the broker says of both queues before a move: {@code messages} in the source, nothing against it. */
    private FirstMoveTest ready(int messages) {
        server.json("search-broker.json");
        return answer(mbean("q"))
                .answer("{\"MessageCount\":" + messages
                        + ",\"ScheduledCount\":0,\"DeliveringCount\":0,\"ConsumerCount\":0}")
                .answer("\"{}\"")
                .answer(mbean("t"))
                .answer("{\"RingSize\":-1,\"LastValue\":false,\"PurgeOnNoConsumers\":false,\"Enabled\":true,"
                        + "\"ConsumerCount\":0}")
                .answer("\"{}\"");
    }

    private FirstMoveTest answer(String value) {
        return respond(
                200, JSON_TYPE, value.startsWith("[{\"status") ? value : "{\"status\":200,\"value\":" + value + "}");
    }

    private FirstMoveTest respond(int status, Map<String, String> headers, String body) {
        server.respond(status, headers, body);
        return this;
    }

    private static String mbean(String queue) {
        return ("[\"org.apache.activemq.artemis:address=%s,broker=\\\"primary\\\",component=addresses,queue=%s,"
                        + "routing-type=\\\"anycast\\\",subcomponent=queues\"]")
                .formatted("\\\"" + queue + "\\\"", "\\\"" + queue + "\\\"");
    }

    private static String rows(int count) {
        return rowsFrom(100, count);
    }

    private static String rowsFrom(int first, int count) {
        return IntStream.range(0, count)
                .mapToObj(i -> "{\"messageID\":" + (first + i) + "}")
                .collect(Collectors.joining(",", "[", "]"));
    }

    private static String moved(int count, String value) {
        return entries(count, "{\"status\":200,\"value\":" + value + "}");
    }

    private static String entries(int count, String entry) {
        return "[" + String.join(",", Collections.nCopies(count, entry)) + "]";
    }

    private static Selection matching(long maximum) {
        return new Selection.ByFilter(
                new MessageFilter("artemis.selector", "n = 1"), Optional.empty(), OptionalLong.of(maximum));
    }

    private BulkOutcome move(long maximum) {
        return move(Selection.first(maximum));
    }

    private BulkOutcome move(Selection selection) {
        try (ClusterConnection cluster = connect("n1")) {
            return cluster.messages()
                    .bulk(SOURCE, Scope.whole(), selection, new MessageAction.Move(TARGET))
                    .orThrow();
        }
    }

    private ClusterConnection connect(String... nodes) {
        return drivers.connect(new ConnectRequest(
                "artemis",
                ClusterSpec.ofNodes(Stream.of(nodes)
                        .map(n -> new NodeSpec(
                                NodeId.of(n),
                                List.of(Endpoint.of(
                                        Plane.MANAGEMENT,
                                        "jolokia",
                                        server.endpoint().toString()))))
                        .toList()),
                CredentialSource.of(Credentials.usernamePassword("artemis", "artemis")),
                ConnectOptions.defaults()));
    }
}
