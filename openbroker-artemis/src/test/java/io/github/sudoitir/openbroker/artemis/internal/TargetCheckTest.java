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
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.LongStream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

/** What is refused before a message is taken, for the states of a broker that are slow or hard to make on a real one. */
class TargetCheckTest {

    private static final Map<String, String> JSON_TYPE = Map.of("Content-Type", "application/json");
    private static final ResourceId SOURCE = ResourceId.of(ArtemisKinds.QUEUE.value(), "q");
    private static final ResourceId TARGET = ResourceId.of(ArtemisKinds.QUEUE.value(), "t");
    private static final Selection ALL = new Selection.All(Optional.empty());
    private static final MessageAction MOVE = new MessageAction.Move(TARGET);
    private static final MessageAction DEAD_LETTER = new MessageAction.DeadLetter();

    private static final String SAFE = "{\"RingSize\":-1,\"LastValue\":false,\"PurgeOnNoConsumers\":false,"
            + "\"Enabled\":true,\"ConsumerCount\":0,\"Filter\":null}";
    private static final String CREATES =
            "{\"deadLetterAddress\":\"dead\",\"autoCreateDeadLetterResources\":true,\"deadLetterQueuePrefix\":\"DLQ.\"}";
    private static final String DROP = "{\"addressFullMessagePolicy\":\"DROP\"}";

    private final FixtureServer server = new FixtureServer();
    private final BrokerDrivers drivers = BrokerDrivers.load();
    private ClusterConnection cluster;

    @BeforeEach
    void connect() {
        cluster = drivers.connect(new ConnectRequest(
                "artemis",
                ClusterSpec.ofNodes(List.of(new NodeSpec(
                        NodeId.of("n1"),
                        List.of(Endpoint.of(
                                Plane.MANAGEMENT, "jolokia", server.endpoint().toString()))))),
                CredentialSource.of(Credentials.usernamePassword("artemis", "artemis")),
                ConnectOptions.defaults()));
        server.json("search-broker.json");
        answer(names(queue("q", "q", "anycast")));
    }

    @AfterEach
    void stop() {
        cluster.close();
        drivers.close();
        server.close();
    }

    /** Each can lose messages later, whether or not it is full now. */
    @ParameterizedTest
    @ValueSource(
            strings = {
                "{\"addressFullMessagePolicy\":\"PAGE\",\"diskFullMessagePolicy\":\"DROP\"}",
                "{\"addressFullMessagePolicy\":\"BLOCK\",\"diskFullMessagePolicy\":\"FAIL\"}",
                "{\"pageLimitBytes\":1000,\"pageFullMessagePolicy\":\"DROP\"}",
                "{\"pageLimitMessages\":1000,\"pageFullMessagePolicy\":\"FAIL\"}"
            })
    void aTargetWhoseSettingsCanLoseMessagesIsRefused(String settings) {
        target(SAFE, settings);

        assertRefused(MOVE);
    }

    /** A page-full policy without a page limit is never used. */
    @ParameterizedTest
    @ValueSource(
            strings = {
                "{\"pageLimitBytes\":-1,\"pageLimitMessages\":-1,\"pageFullMessagePolicy\":\"DROP\"}",
                "{\"pageLimitBytes\":1000,\"pageFullMessagePolicy\":\"BLOCK\"}"
            })
    void aTargetThatPagesOrBlocksIsNotRefused(String settings) {
        target(SAFE, settings).answer("3");

        assertThat(done(MOVE)).isEqualTo(3);
    }

    @ParameterizedTest
    @CsvSource({"0,true", "1,false"})
    void aQueueThatPurgesWithoutConsumersIsRefusedWhileItHasNone(int consumers, boolean refused) {
        target(
                SAFE.replace("\"PurgeOnNoConsumers\":false", "\"PurgeOnNoConsumers\":true")
                        .replace("\"ConsumerCount\":0", "\"ConsumerCount\":" + consumers),
                "{}");
        if (refused) {
            assertRefused(MOVE);
        } else {
            answer("3");
            assertThat(done(MOVE)).isEqualTo(3);
        }
    }

    /** What the driver remembers of the first queue says nothing of the second. */
    @Test
    void aTargetThatWasDeletedAndCreatedAgainIsReadAgain() {
        target(SAFE, "{}").answer("3");
        assertThat(done(MOVE)).isEqualTo(3);

        server.respond(
                200,
                JSON_TYPE,
                "{\"status\":404,\"error_type\":\"javax.management.InstanceNotFoundException\",\"error\":"
                        + "\"javax.management.InstanceNotFoundException : t\"}");
        target(SAFE, DROP);
        assertRefused(MOVE);
    }

    /** Not knowing is not the same as nothing against it. */
    @ParameterizedTest
    @CsvSource(
            delimiter = '|',
            value = {"null | {}", "3 | {}", "SAFE | null", "SAFE | 3"})
    void aTargetThatCannotBeReadIsNotUsed(String attributes, String settings) {
        target(attributes.equals("SAFE") ? SAFE : attributes, settings);

        assertNothingTaken(MOVE, Status.INTERNAL);
    }

    @Test
    void aTargetThatTheBrokerRefusesToShowIsNotUsed() {
        answer(names(queue("t", "t", "anycast")));
        server.respond(200, JSON_TYPE, "{\"status\":403,\"error\":\"not allowed\"}");

        assertNothingTaken(MOVE, Status.INTERNAL);
    }

    // ---- dead-lettering ------------------------------------------------------

    /** The broker creates no dead-letter queue for the dead-letter address itself. */
    @Test
    void aDeadLetteringOnTheDeadLetterAddressIsRefusedWithoutAQueue() {
        settings(CREATES.replace("\"dead\"", "\"q\"")).answer("[]").answer("[]");

        assertRefused(DEAD_LETTER);
    }

    @ParameterizedTest
    @CsvSource({"[],false", "'[{\"messageID\":7}]',true"})
    void theQueueThatTheBrokerCreatedTakesWhatWasSentToTheAddress(String sentElsewhere, boolean refused) {
        settings(CREATES)
                .answer("[]")
                .answer(names(queue("dead", "DLQ.q", "multicast")))
                .answer(names(queue("dead", "DLQ.q", "multicast")))
                .answer(SAFE.replace("null", "\"_AMQ_ORIG_ADDRESS = 'q'\""));
        settings("{}").answer(sentElsewhere);
        if (refused) {
            assertRefused(DEAD_LETTER);
        } else {
            answer("3");
            assertThat(done(DEAD_LETTER)).isEqualTo(3);
        }
    }

    /** It is made on the dead-letter address, whose settings can lose messages like those of any other. */
    @Test
    void theQueueThatTheBrokerWouldCreateIsRefusedOnAnUnsafeAddress() {
        settings(CREATES).answer("[]").answer("[]").answer("[]");
        settings(DROP);

        assertRefused(DEAD_LETTER);
    }

    /** The broker looks for the queue by its name alone, and creates none when it is anywhere. */
    @Test
    void theQueueThatTheBrokerWouldCreateIsRefusedWhenItIsOnAnotherAddress() {
        settings(CREATES).answer("[]").answer("[]").answer(names(queue("earlier", "DLQ.q", "multicast")));

        assertRefused(DEAD_LETTER);
    }

    // ---- messages one by one -------------------------------------------------

    /** A message that is put back at the front while the queue is listed is there again on the next page. */
    @Test
    void aMessageThatIsListedTwiceIsCopiedOnceAndWhatIsLeftIsAnEstimate() {
        target(SAFE, "{}").answer(rows(0, 200)).answer(rows(199, 2));
        for (int i = 0; i < 4; i++) {
            batch(50);
        }
        batch(1);

        BulkOutcome outcome = bulk(ALL, new MessageAction.Copy(TARGET));

        assertThat(outcome.done()).isEqualTo(201);
        assertThat(outcome.end()).isEqualTo(BulkEnd.COMPLETE);
        assertThat(outcome.left()).isEqualTo(Count.estimate(0));
    }

    @Test
    void whatIsLeftIsExactWhenOneLookGaveAllMessages() {
        target(SAFE, "{}").answer(rows(0, 2)).batch(2);

        assertThat(bulk(ALL, new MessageAction.Copy(TARGET)).left()).isEqualTo(Count.exact(0));
    }

    /** Nothing else in the queue is read, however long the queue is. */
    @Test
    void aChosenMessageAtTheFrontIsRetriedWithoutLookingAtTheOthers() {
        answer(page(row(7, "t", "t"), 200)).target(SAFE, "{}").answer("[]").batch(1);

        assertThat(bulk(chosen(7), new MessageAction.Retry()).done()).isEqualTo(1);
        assertThat(server.received())
                .filteredOn(r -> r.body().contains("browse("))
                .hasSize(1);
        assertThat(server.received()).noneMatch(r -> r.body().contains("countMessages"));
    }

    @ParameterizedTest
    @CsvSource({"t,elsewhere,{}", "t,t,DROP"})
    void aChosenMessageThatARetryWouldLoseIsRefused(String queue, String address, String settings) {
        answer("[" + row(7, queue, address) + "]")
                .target(SAFE, settings.equals("DROP") ? DROP : settings)
                .answer("[]");

        assertThatThrownBy(() -> bulk(chosen(7), new MessageAction.Retry()))
                .isInstanceOfSatisfying(
                        BrokerException.class, e -> assertThat(e.status()).isEqualTo(Status.FAILED_PRECONDITION));
        assertThat(server.received()).noneMatch(r -> r.body().contains("retryMessage"));
    }

    /** What arrives after the messages were listed was not checked, so it stays. */
    @Test
    void aShortQueueIsListedBeforeItsOriginsAreLookedFor() {
        answer("{\"MessageCount\":1,\"ScheduledCount\":0}")
                .answer("[" + row(7, "t", "t") + "]")
                .answer("{}")
                .answer("[" + row(7, "t", "t") + "]")
                .target(SAFE, "{}")
                .answer("[]")
                .answer("[]")
                .batch(1);

        assertThat(bulk(ALL, new MessageAction.Retry())).isEqualTo(BulkOutcome.accounted(1, List.of(), "", false));
        assertThat(server.received().getLast().body()).contains("retryMessage(long)");
    }

    /** By id a scheduled message would be left out without a word. */
    @ParameterizedTest
    @CsvSource({"200,0", "1,1"})
    void aLongQueueOrOneWithScheduledMessagesIsRetriedAtOnce(int messages, int scheduled) {
        answer("{\"MessageCount\":" + messages + ",\"ScheduledCount\":" + scheduled + "}")
                .answer("{}")
                .answer("[]")
                .answer("5");

        assertThat(bulk(ALL, new MessageAction.Retry()).done()).isEqualTo(5);
        assertThat(server.received().getLast().body()).contains("retryMessages()");
    }

    /** The broker would count it as retried when it is one of those that stay. */
    @Test
    void aChosenMessageThatIsNotFoundIsNamedAndTheOthersAreRetried() {
        answer("[{\"messageID\":7}," + row(8, "t", "t") + "]")
                .target(SAFE, "{}")
                .answer("[]")
                .answer(hidden(0, 0))
                .answer("[]")
                .answer("[]")
                .answer("[]")
                .batch(1);

        BulkOutcome outcome = bulk(chosen(7, 8, 9), new MessageAction.Retry());

        assertThat(outcome.done()).isEqualTo(1);
        assertThat(outcome.notDone()).extracting(MessageRef::position).containsExactly("7", "9");
        assertThat(outcome.notDoneReason())
                .contains("1 of the messages stay in the queue")
                .contains("not found in the queue: taken, scheduled or held by a consumer");
        assertThat(outcome.left()).isEqualTo(Count.estimate(2));
    }

    /** A browse shows no message that is scheduled or held by a consumer, so nothing says where that one came from. */
    @ParameterizedTest
    @CsvSource({"1,0", "0,1"})
    void aChosenMessageThatCannotBeSeenIsNotRetriedUnchecked(int scheduled, int delivering) {
        answer("[" + row(8, "t", "t") + "]")
                .target(SAFE, "{}")
                .answer("[]")
                .answer(hidden(scheduled, delivering))
                .answer("[]")
                .answer("[" + row(8, "t", "t") + "]")
                .batch(1);

        BulkOutcome outcome = bulk(chosen(8, 9), new MessageAction.Retry());

        assertThat(outcome.done()).isEqualTo(1);
        assertThat(outcome.notDone()).extracting(MessageRef::position).containsExactly("9");
        assertThat(outcome.notDoneReason()).contains("or the queue changed while it was read");
        assertThat(server.received().getLast().body())
                .contains("retryMessage(long)")
                .doesNotContain("[9]");
    }

    /** It can have been given to a consumer while the origins were looked for. */
    @Test
    void aMessageThatWentOutOfSightMeanwhileIsNotRetriedUnchecked() {
        answer("[" + row(8, "t", "t") + "]")
                .target(SAFE, "{}")
                .answer("[]")
                .answer(hidden(0, 0))
                .answer("[]")
                .answer(hidden(0, 1))
                .answer("[" + row(8, "t", "t") + "]")
                .batch(1);

        assertThat(bulk(chosen(8, 9), new MessageAction.Retry()).notDone())
                .extracting(MessageRef::position)
                .containsExactly("9");
    }

    /** Then every message was seen and is safe. Looking for one page by page takes too long in a long queue. */
    @Test
    void aChosenMessageFarBackIsNotLookedForWhenTheQueueHidesNone() {
        answer("[" + row(8, "t", "t") + "]")
                .target(SAFE, "{}")
                .answer("[]")
                .answer(hidden(0, 0))
                .answer("[]")
                .answer(hidden(0, 0))
                .batch(2);

        assertThat(bulk(chosen(8, 9), new MessageAction.Retry()).done()).isEqualTo(2);
    }

    @Test
    void whatWasRetriedIsReportedAlsoWhenTheOthersCannotBeCounted() {
        answer("{\"MessageCount\":2000,\"ScheduledCount\":0}")
                .answer("{}")
                .answer("[{\"messageID\":1}]")
                .answer("[" + row(5000, "t", "t") + "]")
                .target(SAFE, "{}")
                .answer("[]")
                .answer("[]");
        for (int page = 0; page < 5; page++) {
            answer(rows(page * 200, 200));
        }
        answer("[" + row(5000, "t", "t") + "]").batch(1);
        // The broker answers nothing more.

        BulkOutcome outcome = bulk(ALL, new MessageAction.Retry());

        assertThat(outcome.done()).isEqualTo(1);
        assertThat(outcome.notDone()).hasSize(1000);
        assertThat(outcome.end()).isEqualTo(BulkEnd.PARTIAL);
        assertThat(outcome.left())
                .isInstanceOfSatisfying(
                        Count.Unavailable.class,
                        left -> assertThat(left.reason()).contains("could not be counted"));
    }

    @Test
    void aChosenMessageWithoutAnOriginStaysAndIsNamed() {
        answer("[{\"messageID\":7}," + row(8, "t", "t") + "]")
                .target(SAFE, "{}")
                .answer("[]")
                .batch(1);

        BulkOutcome outcome = bulk(chosen(7, 8), new MessageAction.Retry());

        assertThat(outcome.done()).isEqualTo(1);
        assertThat(outcome.notDone()).extracting(MessageRef::position).containsExactly("7");
    }

    /** A message on orders.new would go to the divert, which is not on the address of the queue. */
    @Test
    void aRetryToAWildcardAddressIsRefusedForADivertOnOneItCovers() {
        answer("[" + row(7, "t", "orders.new") + "]")
                .answer(names(queue("orders.#", "t", "anycast")))
                .answer(SAFE)
                .settings("{}")
                .answer(names("address=\\\"orders.new\\\",broker=\\\"primary\\\",component=addresses,"
                        + "divert=\\\"d\\\",subcomponent=diverts"))
                .answer("{\"UniqueName\":\"d\",\"Exclusive\":true}");

        assertThatThrownBy(() -> bulk(chosen(7), new MessageAction.Retry()))
                .isInstanceOf(BrokerException.class)
                .hasMessageContaining("exclusive divert d");
    }

    @ParameterizedTest
    @CsvSource({"dead,true,true", "dead,false,false", "#,true,true", "other.#,true,false"})
    void onlyAnExclusiveDivertOnTheDeadLetterAddressIsRefused(String on, boolean exclusive, boolean refused) {
        settings("{\"deadLetterAddress\":\"dead\"}")
                .answer(names("address=\\\"" + on + "\\\",broker=\\\"primary\\\",component=addresses,"
                        + "divert=\\\"d\\\",subcomponent=diverts"));
        if (!on.startsWith("other")) {
            answer("{\"UniqueName\":\"d\",\"Exclusive\":" + exclusive + "}");
        }
        if (refused) {
            assertRefused(DEAD_LETTER);
        } else {
            answer(names(queue("dead", "d1", "anycast")));
            answer(names(queue("dead", "d1", "anycast"))).answer(SAFE);
            settings("{}").answer("3");
            assertThat(done(DEAD_LETTER)).isEqualTo(3);
        }
    }

    @ParameterizedTest
    @CsvSource({
        "orders,orders,true",
        "orders,orders.eu,false",
        "orders.*,orders.eu,true",
        "orders.*,orders,false",
        "orders.*,orders.eu.new,false",
        "orders.#,orders,true",
        "orders.#,orders.eu.new,true",
        "#,orders.eu,true",
        "#.new,orders.eu.new,true",
        "ord*,orders,false"
    })
    void aWildcardAddressCoversWhatTheBrokerRoutesThroughIt(String pattern, String address, boolean covers) {
        assertThat(TargetCheck.covers(pattern, address)).isEqualTo(covers);
    }

    // ---- the fake broker -----------------------------------------------------

    private void assertRefused(MessageAction action) {
        assertNothingTaken(action, Status.FAILED_PRECONDITION);
    }

    private void assertNothingTaken(MessageAction action, Status status) {
        int before = server.received().size();
        assertThatThrownBy(() -> done(action))
                .isInstanceOfSatisfying(
                        BrokerException.class, e -> assertThat(e.status()).isEqualTo(status));
        assertThat(server.received().subList(before, server.received().size()))
                .noneMatch(request -> request.body().contains("moveMessages")
                        || request.body().contains("sendMessagesToDeadLetterAddress"));
    }

    private long done(MessageAction action) {
        return bulk(ALL, action).done();
    }

    private BulkOutcome bulk(Selection selection, MessageAction action) {
        return cluster.messages().bulk(SOURCE, Scope.whole(), selection, action).orThrow();
    }

    private static Selection chosen(long... ids) {
        return new Selection.ById(LongStream.of(ids)
                .mapToObj(id -> new MessageRef(SOURCE, Shard.node(NodeId.of("n1")), String.valueOf(id)))
                .collect(Collectors.toSet()));
    }

    private static String hidden(int scheduled, int delivering) {
        return "{\"ScheduledCount\":" + scheduled + ",\"DeliveringCount\":" + delivering + "}";
    }

    private static String row(long id, String queue, String address) {
        return "{\"messageID\":" + id + ",\"StringProperties\":{\"_AMQ_ORIG_QUEUE\":\"" + queue
                + "\",\"_AMQ_ORIG_ADDRESS\":\"" + address + "\"}}";
    }

    /** A page that starts with the row and is as long as asked. */
    private static String page(String row, int size) {
        return "[" + row + "," + rows(1000, size - 1).substring(1);
    }

    private static String rows(int first, int count) {
        return IntStream.range(first, first + count)
                .mapToObj(id -> "{\"messageID\":" + id + "}")
                .collect(Collectors.joining(",", "[", "]"));
    }

    /** The answers to as many operations, all of them done. */
    private TargetCheckTest batch(int size) {
        server.respond(
                200,
                JSON_TYPE,
                "[" + String.join(",", Collections.nCopies(size, "{\"status\":200,\"value\":true}")) + "]");
        return this;
    }

    private TargetCheckTest target(String attributes, String settings) {
        return answer(names(queue("t", "t", "anycast"))).answer(attributes).settings(settings);
    }

    /** The broker gives address settings as JSON in a string. */
    private TargetCheckTest settings(String json) {
        return answer("\"" + json.replace("\"", "\\\"") + "\"");
    }

    private TargetCheckTest answer(String value) {
        server.respond(200, JSON_TYPE, "{\"status\":200,\"value\":" + value + "}");
        return this;
    }

    private static String names(String properties) {
        return "[\"org.apache.activemq.artemis:" + properties + "\"]";
    }

    private static String queue(String address, String name, String routingType) {
        return "address=\\\"" + address + "\\\",broker=\\\"primary\\\",component=addresses,queue=\\\"" + name
                + "\\\",routing-type=\\\"" + routingType + "\\\",subcomponent=queues";
    }
}
