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
import io.github.sudoitir.openbroker.messaging.MessageAction;
import io.github.sudoitir.openbroker.messaging.Selection;
import io.github.sudoitir.openbroker.model.ResourceId;
import io.github.sudoitir.openbroker.model.Scope;
import java.util.List;
import java.util.Map;
import java.util.Optional;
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
    private static final MessageAction MOVE = new MessageAction.Move(ResourceId.of(ArtemisKinds.QUEUE.value(), "t"));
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
        settings(CREATES).answer("[]").answer("[]");
        settings(DROP);

        assertRefused(DEAD_LETTER);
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
        return cluster.messages()
                .bulk(SOURCE, Scope.whole(), new Selection.All(Optional.empty()), action)
                .orThrow()
                .done();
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
