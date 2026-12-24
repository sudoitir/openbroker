package io.github.sudoitir.openbroker.artemis;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.sudoitir.openbroker.BrokerDrivers;
import io.github.sudoitir.openbroker.BrokerException;
import io.github.sudoitir.openbroker.ClusterConnection;
import io.github.sudoitir.openbroker.NodeId;
import io.github.sudoitir.openbroker.Status;
import io.github.sudoitir.openbroker.messaging.BrowseRequest;
import io.github.sudoitir.openbroker.messaging.BulkOutcome;
import io.github.sudoitir.openbroker.messaging.Disposition;
import io.github.sudoitir.openbroker.messaging.Message;
import io.github.sudoitir.openbroker.messaging.MessageAction;
import io.github.sudoitir.openbroker.messaging.MessageBody;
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
import io.github.sudoitir.openbroker.model.Scope;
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
        assertThat(BROKER.execInContainer(
                                "/var/lib/artemis-instance/bin/artemis",
                                "producer",
                                "--protocol",
                                "amqp",
                                "--user",
                                TestBroker.USER,
                                "--password",
                                TestBroker.PASSWORD,
                                "--destination",
                                "queue://" + origin.name(),
                                "--message-count",
                                "20")
                        .getExitCode())
                .isZero();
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

    private static void disable(ResourceId queue) {
        ArtemisJolokia jolokia = jolokia();
        assertThat(jolokia.single(JolokiaRequest.exec(
                                ArtemisMBeans.queue(jolokia.brokerName(), queue.name(), queue.name(), "anycast"),
                                "disable()"))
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
