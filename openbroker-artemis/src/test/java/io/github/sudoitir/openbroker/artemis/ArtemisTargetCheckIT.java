package io.github.sudoitir.openbroker.artemis;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.sudoitir.openbroker.BrokerDrivers;
import io.github.sudoitir.openbroker.BrokerException;
import io.github.sudoitir.openbroker.ClusterConnection;
import io.github.sudoitir.openbroker.NodeId;
import io.github.sudoitir.openbroker.Status;
import io.github.sudoitir.openbroker.messaging.BrowsePage;
import io.github.sudoitir.openbroker.messaging.BrowseRequest;
import io.github.sudoitir.openbroker.messaging.BulkEnd;
import io.github.sudoitir.openbroker.messaging.BulkOutcome;
import io.github.sudoitir.openbroker.messaging.BulkPreview;
import io.github.sudoitir.openbroker.messaging.Count;
import io.github.sudoitir.openbroker.messaging.Disposition;
import io.github.sudoitir.openbroker.messaging.Message;
import io.github.sudoitir.openbroker.messaging.MessageAction;
import io.github.sudoitir.openbroker.messaging.MessageBody;
import io.github.sudoitir.openbroker.messaging.MessageFilter;
import io.github.sudoitir.openbroker.messaging.MessageHeaders;
import io.github.sudoitir.openbroker.messaging.MessageRef;
import io.github.sudoitir.openbroker.messaging.OutboundMessage;
import io.github.sudoitir.openbroker.messaging.Position;
import io.github.sudoitir.openbroker.messaging.PropertyValue;
import io.github.sudoitir.openbroker.messaging.Receiver;
import io.github.sudoitir.openbroker.messaging.ReceiverOptions;
import io.github.sudoitir.openbroker.messaging.Selection;
import io.github.sudoitir.openbroker.messaging.SendTarget;
import io.github.sudoitir.openbroker.messaging.Sender;
import io.github.sudoitir.openbroker.messaging.SenderOptions;
import io.github.sudoitir.openbroker.model.Attributes;
import io.github.sudoitir.openbroker.model.ResourceId;
import io.github.sudoitir.openbroker.model.ResourcePath;
import io.github.sudoitir.openbroker.model.RouteEndpoint;
import io.github.sudoitir.openbroker.model.Scope;
import io.github.sudoitir.openbroker.model.StandardAttributes;
import io.github.sudoitir.openbroker.operation.Operation;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

/** An action that sends messages somewhere is refused when that place can lose them, before any is taken (ADR-0059). */
@Testcontainers
class ArtemisTargetCheckIT {

    @Container
    static final GenericContainer<?> BROKER = TestBroker.container();

    private static final String DROP =
            "{\"maxSizeBytes\":30000,\"pageSizeBytes\":10000,\"addressFullMessagePolicy\":\"DROP\"}";
    private static final String FAIL = DROP.replace("DROP", "FAIL");

    private static final Selection ALL = new Selection.All(Optional.empty());

    enum Unsafe {
        DROPS_WHEN_FULL,
        FAILS_WHEN_FULL,
        DISABLED;

        void apply(ResourceId queue) {
            switch (this) {
                case DROPS_WHEN_FULL -> settings(queue, DROP);
                case FAILS_WHEN_FULL -> settings(queue, FAIL);
                case DISABLED -> disable(queue);
            }
        }
    }

    private static BrokerDrivers drivers;
    private static ClusterConnection connection;

    @BeforeAll
    static void connect() {
        drivers = BrokerDrivers.of(List.of(new ArtemisDriver()));
        connection = drivers.connect(TestBroker.request(BROKER, TestBroker.USER, TestBroker.PASSWORD));
    }

    @AfterAll
    static void close() {
        drivers.close();
    }

    @ParameterizedTest
    @CsvSource({
        "DROPS_WHEN_FULL,false", "DROPS_WHEN_FULL,true",
        "FAILS_WHEN_FULL,false", "FAILS_WHEN_FULL,true",
        "DISABLED,false", "DISABLED,true"
    })
    void aMoveIsRefused(Unsafe unsafe, boolean chosen) {
        ResourceId source = queue(Map.of());
        ResourceId target = queue(Map.of());
        unsafe.apply(target);
        send(source, 20, 2000, Optional.empty());

        assertRefused(source, chosen ? chosen(source) : ALL, new MessageAction.Move(target));
    }

    @ParameterizedTest
    @EnumSource(Unsafe.class)
    void aCopyIsRefused(Unsafe unsafe) {
        ResourceId source = queue(Map.of());
        ResourceId target = queue(Map.of());
        unsafe.apply(target);
        send(source, 20, 2000, Optional.empty());

        assertRefused(source, ALL, new MessageAction.Copy(target));
    }

    @ParameterizedTest
    @CsvSource({
        "DROPS_WHEN_FULL,false", "DROPS_WHEN_FULL,true",
        "FAILS_WHEN_FULL,false", "FAILS_WHEN_FULL,true",
        "DISABLED,false", "DISABLED,true"
    })
    void aDeadLetteringIsRefused(Unsafe unsafe, boolean chosen) {
        ResourceId source = queue(Map.of());
        ResourceId deadLetters = queue(Map.of());
        settings(source, deadLetterTo(deadLetters.name()));
        unsafe.apply(deadLetters);
        send(source, 20, 2000, Optional.empty());

        assertRefused(source, chosen ? chosen(source) : ALL, new MessageAction.DeadLetter());
    }

    /** The broker deletes the messages, and answers how many. */
    @ParameterizedTest
    @ValueSource(strings = {"", "tck.first.nowhere"})
    void aDeadLetteringToNoQueueIsRefused(String address) {
        ResourceId source = queue(Map.of());
        settings(source, deadLetterTo(address));
        send(source, 5, 10, Optional.empty());

        assertThatThrownBy(() -> bulk(source, ALL, new MessageAction.DeadLetter()))
                .isInstanceOfSatisfying(
                        BrokerException.class, e -> assertThat(e.status()).isEqualTo(Status.FAILED_PRECONDITION));
        assertThat(take(source, Integer.MAX_VALUE)).hasSize(5);
    }

    @ParameterizedTest
    @CsvSource({
        "DROPS_WHEN_FULL,false", "DROPS_WHEN_FULL,true",
        "FAILS_WHEN_FULL,false", "FAILS_WHEN_FULL,true",
        "DISABLED,false", "DISABLED,true"
    })
    void aRetryIsRefused(Unsafe unsafe, boolean chosen) {
        ResourceId origin = queue(Map.of());
        ResourceId deadLetters = queue(Map.of());
        settings(origin, deadLetterTo(deadLetters.name()));
        send(origin, 20, 2000, Optional.empty());
        assertThat(bulk(origin, ALL, new MessageAction.DeadLetter()).done()).isEqualTo(20);
        unsafe.apply(origin);

        assertRefused(deadLetters, chosen ? chosen(deadLetters) : ALL, new MessageAction.Retry());
    }

    /** Up to 2.33 at least, the broker does not name the queue of an AMQP message where it groups messages by it. */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void aRetryOfAmqpMessagesIsRefused(boolean chosen) throws Exception {
        ResourceId origin = queue(Map.of());
        ResourceId deadLetters = queue(Map.of());
        settings(origin, deadLetterTo(deadLetters.name()));
        produce(origin, "amqp");
        assertThat(bulk(origin, ALL, new MessageAction.DeadLetter()).done()).isEqualTo(20);
        disable(origin);

        assertRefused(deadLetters, chosen ? chosen(deadLetters) : ALL, new MessageAction.Retry());
    }

    /** The queue of one message says nothing against another one. */
    @Test
    void chosenMessagesAreRetriedWhenOnlyOthersComeFromAnUnsafeQueue() {
        ResourceId safe = queue(Map.of());
        ResourceId unsafe = queue(Map.of());
        ResourceId deadLetters = queue(Map.of());
        for (ResourceId origin : List.of(safe, unsafe)) {
            settings(origin, deadLetterTo(deadLetters.name()));
            send(origin, 3, 10, Optional.empty());
            assertThat(bulk(origin, ALL, new MessageAction.DeadLetter()).done()).isEqualTo(3);
        }
        disable(unsafe);
        Set<MessageRef> fromSafe = page(deadLetters).stream()
                .filter(m -> m.headers().origin().orElseThrow().startsWith(safe.name()))
                .map(Message::ref)
                .collect(Collectors.toSet());
        assertThat(fromSafe).hasSize(3);

        assertThat(bulk(deadLetters, new Selection.ById(fromSafe), new MessageAction.Retry())
                        .done())
                .isEqualTo(3);
        assertRefusedStatus(deadLetters, ALL, new MessageAction.Retry());
        assertThat(take(safe, Integer.MAX_VALUE)).hasSize(3);
        assertThat(take(deadLetters, Integer.MAX_VALUE)).hasSize(3);
    }

    /** Where the broker lists messages by a filter, it looks at the first 200 of the queue only. */
    @Test
    void aChosenMessageFarBackInTheQueueIsNotRetriedToAnUnsafeQueue() {
        ResourceId safe = queue(Map.of());
        ResourceId unsafe = queue(Map.of());
        ResourceId deadLetters = queue(Map.of());
        deadLettered(safe, deadLetters, 249);
        deadLettered(unsafe, deadLetters, 1);
        deadLettered(safe, deadLetters, 50);
        disable(unsafe);
        List<Message> messages = everyPage(deadLetters);
        assertThat(messages).hasSize(300);
        Message fromUnsafe = messages.stream()
                .filter(m -> m.headers().origin().orElseThrow().startsWith(unsafe.name()))
                .findFirst()
                .orElseThrow();

        assertRefusedStatus(deadLetters, new Selection.ById(Set.of(fromUnsafe.ref())), new MessageAction.Retry());
        assertThat(count(deadLetters)).isEqualTo(300);

        BulkOutcome last =
                bulk(deadLetters, new Selection.ById(Set.of(messages.getLast().ref())), new MessageAction.Retry());
        assertThat(last.done()).isEqualTo(1);
        assertThat(count(deadLetters)).isEqualTo(299);
        assertThat(count(safe)).isEqualTo(1);
    }

    @Test
    void theRefusalOfAWholeRetrySaysThatMessagesCanBeChosen() {
        ResourceId origin = queue(Map.of());
        ResourceId deadLetters = queue(Map.of());
        deadLettered(origin, deadLetters, 1);
        disable(origin);

        assertThatThrownBy(() -> bulk(deadLetters, ALL, new MessageAction.Retry()))
                .isInstanceOf(BrokerException.class)
                .hasMessageContaining(origin.name())
                .hasMessageContaining("chosen by id");
    }

    enum Chosen {
        ALL,
        MATCHING,
        BY_ID;

        Selection of(ResourceId queue) {
            return switch (this) {
                case ALL -> ArtemisTargetCheckIT.ALL;
                case MATCHING ->
                    new Selection.ByFilter(new MessageFilter("artemis.selector", "n IS NOT NULL"), Optional.empty());
                case BY_ID -> chosen(queue);
            };
        }
    }

    /** The broker leaves such a message where it is, and counts it as retried. */
    @ParameterizedTest
    @EnumSource(Chosen.class)
    void aRetryNamesTheMessagesWhoseQueueIsGone(Chosen which) {
        ResourceId here = queue(Map.of());
        ResourceId gone = queue(Map.of());
        ResourceId deadLetters = queue(Map.of());
        deadLettered(gone, deadLetters, 5);
        deadLettered(here, deadLetters, 4);
        send(deadLetters, 2, 10, Optional.empty());
        Set<MessageRef> stay = page(deadLetters).stream()
                .filter(m -> !m.headers().origin().orElse("").startsWith(here.name()))
                .map(Message::ref)
                .collect(Collectors.toSet());
        assertThat(stay).hasSize(7);
        delete(gone);

        BulkOutcome outcome = bulk(deadLetters, which.of(deadLetters), new MessageAction.Retry());

        assertThat(outcome.done()).isEqualTo(4);
        assertThat(outcome.end()).isEqualTo(BulkEnd.PARTIAL);
        assertThat(outcome.notDone()).containsExactlyInAnyOrderElementsOf(stay);
        assertThat(outcome.notDoneReason()).contains(gone.name());
        assertThat(take(here, Integer.MAX_VALUE)).hasSize(4);
        assertThat(take(deadLetters, Integer.MAX_VALUE)).hasSize(7);
    }

    /** Up to 2.44 at least, the broker groups and counts the first 200 messages only. */
    @Test
    void aRetryOfALongQueueNamesTheMessagesWhoseQueueIsGone() {
        ResourceId here = queue(Map.of());
        ResourceId gone = queue(Map.of());
        ResourceId deadLetters = queue(Map.of());
        deadLettered(here, deadLetters, 230);
        deadLettered(gone, deadLetters, 5);
        delete(gone);

        BulkOutcome outcome = bulk(deadLetters, ALL, new MessageAction.Retry());

        assertThat(outcome.done()).isEqualTo(230);
        assertThat(outcome.notDone()).hasSize(5);
        assertThat(count(here)).isEqualTo(230);
        assertThat(count(deadLetters)).isEqualTo(5);
    }

    /** The broker sends a retried message to its original address, where the queue no longer is. */
    @ParameterizedTest
    @EnumSource(Chosen.class)
    void aRetryToAQueueThatIsNowOnAnotherAddressIsRefused(Chosen which) {
        ResourceId origin = queue(Map.of());
        ResourceId deadLetters = queue(Map.of());
        deadLettered(origin, deadLetters, 20);
        delete(origin);
        createQueue(origin.name(), origin.name() + ".elsewhere", "ANYCAST", "");

        assertRefused(deadLetters, which.of(deadLetters), new MessageAction.Retry());
    }

    @ParameterizedTest
    @EnumSource(Chosen.class)
    void aRetryThroughAnExclusiveDivertIsRefused(Chosen which) {
        ResourceId origin = queue(Map.of());
        ResourceId deadLetters = queue(Map.of());
        deadLettered(origin, deadLetters, 20);
        String divert = divertToNowhere(origin.name());

        assertThatThrownBy(() -> bulk(deadLetters, which.of(deadLetters), new MessageAction.Retry()))
                .isInstanceOfSatisfying(
                        BrokerException.class, e -> assertThat(e.status()).isEqualTo(Status.FAILED_PRECONDITION))
                .hasMessageContaining(divert);
        assertThat(take(deadLetters, Integer.MAX_VALUE)).hasSize(20);
    }

    @Test
    void aDeadLetteringThroughAnExclusiveDivertIsRefused() {
        ResourceId source = queue(Map.of());
        ResourceId deadLetters = queue(Map.of());
        settings(source, deadLetterTo(deadLetters.name()));
        send(source, 20, 10, Optional.empty());
        String divert = divertToNowhere(deadLetters.name());

        assertThatThrownBy(() -> bulk(source, ALL, new MessageAction.DeadLetter()))
                .isInstanceOfSatisfying(
                        BrokerException.class, e -> assertThat(e.status()).isEqualTo(Status.FAILED_PRECONDITION))
                .hasMessageContaining(divert);
        assertThat(take(source, Integer.MAX_VALUE)).hasSize(20);
    }

    /** The broker answers that it dead-lettered the messages, and no queue takes them. */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void aDeadLetteringToQueuesThatAllFilterIsRefused(boolean chosen) {
        ResourceId source = queue(Map.of());
        String address = source.name() + ".dead";
        createQueue(address + ".a", address, "MULTICAST", "kind = 'a'");
        createQueue(address + ".b", address, "ANYCAST", "kind = 'b'");
        settings(source, deadLetterTo(address));
        send(source, 20, 10, Optional.empty());

        assertRefused(source, chosen ? chosen(source) : ALL, new MessageAction.DeadLetter());
    }

    /** One queue that keeps every message is enough. */
    @Test
    void aDeadLetteringIsAllowedWhenOneQueueKeepsEveryMessage() {
        ResourceId source = queue(Map.of());
        String address = source.name() + ".dead";
        createQueue(address + ".keeps", address, "MULTICAST", "");
        createQueue(address + ".filters", address, "MULTICAST", "kind = 'a'");
        createQueue(address + ".disabled", address, "MULTICAST", "");
        disable(address, address + ".disabled", "multicast");
        settings(source, deadLetterTo(address));
        send(source, 20, 10, Optional.empty());

        BulkPreview preview = connection.messages().preview(source, Scope.whole(), ALL, new MessageAction.DeadLetter());
        assertThat(preview.refused()).isFalse();
        assertThat(preview.messages()).isEqualTo(Count.exact(20));
        assertThat(preview.notices())
                .anySatisfy(notice -> assertThat(notice.text()).contains(address + ".disabled"));

        assertThat(bulk(source, ALL, new MessageAction.DeadLetter()).done()).isEqualTo(20);
        assertThat(take(new ResourceId(ArtemisKinds.QUEUE, ResourcePath.of(address + ".keeps")), Integer.MAX_VALUE))
                .hasSize(20);
    }

    /** Of the anycast queues of an address one takes the message, and it can be the one that loses it. */
    @Test
    void aDeadLetteringThatCanGoToAnUnsafeQueueInsteadIsRefused() {
        ResourceId source = queue(Map.of());
        String address = source.name() + ".dead";
        createQueue(address + ".keeps", address, "ANYCAST", "");
        createQueue(address + ".disabled", address, "ANYCAST", "");
        disable(address, address + ".disabled", "anycast");
        settings(source, deadLetterTo(address));
        send(source, 20, 10, Optional.empty());

        assertRefused(source, ALL, new MessageAction.DeadLetter());
    }

    /**
     * The queue that the broker creates takes what was sent to the address, and not what was sent to the queue on it: then
     * the messages stay where they are.
     */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void aDeadLetteringToAQueueThatTheBrokerCreatesLosesNothing(boolean toTheQueue) throws Exception {
        ResourceId source = queue(Map.of());
        String address = source.name() + ".dead";
        settings(source, createsDeadLetterQueueOn(address));
        if (toTheQueue) {
            send(source, 20, 10, Optional.empty());
        } else {
            produce(source, "core");
        }
        ResourceId created = new ResourceId(ArtemisKinds.QUEUE, ResourcePath.of("DLQ." + source.name()));

        if (toTheQueue) {
            assertRefused(source, ALL, new MessageAction.DeadLetter());
        } else {
            assertThat(bulk(source, ALL, new MessageAction.DeadLetter()).done()).isEqualTo(20);
            assertThat(take(created, Integer.MAX_VALUE)).hasSize(20);
        }
    }

    /**
     * The broker looks for its dead-letter queue by the name alone, so one on another address, such as an earlier
     * dead-letter address, keeps it from creating one, and the messages have nowhere to go.
     */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void aDeadLetteringIsRefusedWhenTheQueueToCreateIsOnAnotherAddress(boolean chosen) throws Exception {
        ResourceId source = queue(Map.of());
        createQueue("DLQ." + source.name(), source.name() + ".earlier", "MULTICAST", "");
        settings(source, createsDeadLetterQueueOn(source.name() + ".dead"));
        produce(source, "core");

        assertRefused(source, chosen ? chosen(source) : ALL, new MessageAction.DeadLetter());
    }

    /** The queue that the broker creates is made by the settings of its address. */
    @ParameterizedTest
    @ValueSource(
            strings = {
                "{\"defaultPurgeOnNoConsumers\":true}",
                "{\"defaultRingSize\":5}",
                "{\"defaultLastValueQueue\":true}",
                "{\"defaultLastValueKey\":\"n\"}"
            })
    void aDeadLetteringIsRefusedWhenTheQueueToCreateWouldLoseMessages(String defaults) throws Exception {
        ResourceId source = queue(Map.of());
        String address = source.name() + ".dead";
        settings(source, createsDeadLetterQueueOn(address));
        settings(address(address), defaults);
        produce(source, "core");

        assertRefused(source, ALL, new MessageAction.DeadLetter());
    }

    @ParameterizedTest
    @EnumSource(Chosen.class)
    void amqpMessagesAreRetried(Chosen which) throws Exception {
        ResourceId origin = queue(Map.of());
        ResourceId deadLetters = queue(Map.of());
        settings(origin, deadLetterTo(deadLetters.name()));
        produce(origin, "amqp");
        assertThat(bulk(origin, ALL, new MessageAction.DeadLetter()).done()).isEqualTo(20);

        Selection selection = which == Chosen.MATCHING
                ? new Selection.ByFilter(new MessageFilter("artemis.selector", "AMQPriority = 4"), Optional.empty())
                : which.of(deadLetters);
        assertThat(bulk(deadLetters, selection, new MessageAction.Retry()))
                .isEqualTo(BulkOutcome.accounted(20, List.of(), "", false));
        assertThat(take(origin, Integer.MAX_VALUE)).hasSize(20);
    }

    /** Has the broker's own tool send 20 messages to the address of the queue. */
    private static void produce(ResourceId queue, String protocol) throws Exception {
        assertThat(BROKER.execInContainer(
                                "/var/lib/artemis-instance/bin/artemis",
                                "producer",
                                "--protocol",
                                protocol,
                                "--user",
                                TestBroker.USER,
                                "--password",
                                TestBroker.PASSWORD,
                                "--destination",
                                "queue://" + queue.name(),
                                "--message-count",
                                "20")
                        .getExitCode())
                .isZero();
    }

    /** Sends the messages to the queue, and dead-letters all of them. */
    private static void deadLettered(ResourceId origin, ResourceId deadLetters, int count) {
        settings(origin, deadLetterTo(deadLetters.name()));
        send(origin, count, 10, Optional.empty());
        assertThat(bulk(origin, ALL, new MessageAction.DeadLetter()).done()).isEqualTo(count);
    }

    private static List<Message> everyPage(ResourceId queue) {
        List<Message> out = new ArrayList<>();
        Position from = Position.earliest();
        while (true) {
            BrowsePage page = connection
                    .messages()
                    .browse(queue, Scope.whole(), new BrowseRequest(from, 100, Optional.empty(), 1024));
            out.addAll(page.messages());
            if (page.messages().isEmpty() || page.next().isEmpty()) {
                return out;
            }
            from = Position.after(page.next().get());
        }
    }

    private static long count(ResourceId queue) {
        return connection
                                .messages()
                                .count(queue, Scope.whole(), Optional.empty())
                                .orThrow()
                                .count()
                        instanceof Count.Exact(long value)
                ? value
                : -1;
    }

    private static void delete(ResourceId queue) {
        connection
                .operations()
                .execute(queue, new Operation.Delete(false, true), Scope.whole())
                .orThrow();
    }

    private static void createQueue(String name, String address, String routingType, String filter) {
        JolokiaResponse res = jolokia()
                .execOnBroker(
                        "createQueue(java.lang.String)",
                        "{\"name\":\"" + name + "\",\"address\":\"" + address + "\",\"routing-type\":\"" + routingType
                                + "\",\"durable\":true,\"auto-delete\":false"
                                + (filter.isEmpty() ? "" : ",\"filter-string\":\"" + filter + "\"")
                                + "}");
        assertThat(res.ok()).as(res.toString()).isTrue();
    }

    private static String divertToNowhere(String address) {
        String name = "divert." + address;
        connection
                .operations()
                .execute(
                        new ResourceId(ArtemisKinds.DIVERT, ResourcePath.of(name)),
                        new Operation.Create(Attributes.builder()
                                .put(StandardAttributes.ROUTE_SOURCE, new RouteEndpoint.Local(address(address)))
                                .put(StandardAttributes.ROUTE_TARGET, new RouteEndpoint.Local(address(address + ".x")))
                                .putRaw("artemis.exclusive", true)
                                .build()),
                        Scope.whole())
                .orThrow();
        return name;
    }

    private static ResourceId address(String name) {
        return new ResourceId(ArtemisKinds.ADDRESS, ResourcePath.of(name));
    }

    private static void assertRefused(ResourceId source, Selection selection, MessageAction action) {
        assertRefusedStatus(source, selection, action);
        assertThat(take(source, Integer.MAX_VALUE)).hasSize(20);
    }

    private static void assertRefusedStatus(ResourceId source, Selection selection, MessageAction action) {
        assertThatThrownBy(() -> bulk(source, selection, action))
                .isInstanceOfSatisfying(
                        BrokerException.class, e -> assertThat(e.status()).isEqualTo(Status.FAILED_PRECONDITION));
    }

    private static Selection chosen(ResourceId queue) {
        return new Selection.ById(page(queue).stream().map(Message::ref).collect(Collectors.toSet()));
    }

    private static List<Message> page(ResourceId queue) {
        return connection
                .messages()
                .browse(queue, Scope.whole(), new BrowseRequest(Position.earliest(), 100, Optional.empty(), 1024))
                .messages();
    }

    private static BulkOutcome bulk(ResourceId source, Selection selection, MessageAction action) {
        return connection
                .messages()
                .bulk(source, Scope.whole(), selection, action)
                .orThrow();
    }

    private static String deadLetterTo(String address) {
        return "{\"deadLetterAddress\":\"" + address + "\",\"autoCreateDeadLetterResources\":false}";
    }

    private static String createsDeadLetterQueueOn(String address) {
        return "{\"deadLetterAddress\":\"" + address
                + "\",\"autoCreateDeadLetterResources\":true,\"deadLetterQueuePrefix\":\"DLQ.\"}";
    }

    private static void disable(ResourceId queue) {
        disable(queue.name(), queue.name(), "anycast");
    }

    private static void disable(String address, String queue, String routingType) {
        ArtemisJolokia jolokia = jolokia();
        assertThat(jolokia.single(JolokiaRequest.exec(
                                ArtemisMBeans.queue(jolokia.brokerName(), address, queue, routingType), "disable()"))
                        .ok())
                .isTrue();
    }

    private static ResourceId queue(Map<String, Object> attributes) {
        ResourceId id = new ResourceId(
                ArtemisKinds.QUEUE,
                ResourcePath.of("tck.first." + UUID.randomUUID().toString().substring(0, 8)));
        Attributes.Builder all = Attributes.builder();
        attributes.forEach(all::putRaw);
        connection
                .operations()
                .execute(id, new Operation.Create(all.build()), Scope.whole())
                .orThrow();
        return id;
    }

    private static void settings(ResourceId queue, String json) {
        JolokiaResponse res =
                jolokia().execOnBroker("addAddressSettings(java.lang.String,java.lang.String)", queue.name(), json);
        assertThat(res.ok()).as(res.toString()).isTrue();
    }

    private static ArtemisJolokia jolokia() {
        return connection.unwrap(ArtemisManagement.class).orElseThrow().jolokia(NodeId.of("primary"));
    }

    /** Sends {@code count} messages, each with its place in the property {@code n}. */
    private static void send(ResourceId queue, int count, int size, Optional<Instant> deliverAt) {
        try (Sender sender = connection
                .transport()
                .orElseThrow()
                .sender(SendTarget.subscription(queue), Scope.whole(), SenderOptions.defaults())) {
            for (int i = 0; i < count; i++) {
                sender.send(new OutboundMessage(
                        MessageHeaders.builder()
                                .deliverAt(deliverAt.orElse(null))
                                .build(),
                        Map.of("n", PropertyValue.of(String.valueOf(i))),
                        MessageBody.of(new byte[size]),
                        Map.of()));
            }
        }
    }

    /** Receives and accepts up to {@code most} messages, until none comes for a while; the value of {@code n} of each. */
    private static List<PropertyValue> take(ResourceId queue, int most) {
        List<PropertyValue> out = new ArrayList<>();
        try (Receiver receiver =
                connection.transport().orElseThrow().receiver(queue, Scope.whole(), ReceiverOptions.consume())) {
            while (out.size() < most) {
                List<Message> next = receiver.receive(Math.min(100, most - out.size()), Duration.ofSeconds(3));
                if (next.isEmpty()) {
                    break;
                }
                for (Message m : next) {
                    receiver.settle(m, Disposition.accept());
                    out.add(m.properties().get("n"));
                }
            }
        }
        return out;
    }
}
