package io.github.sudoitir.openbroker.artemis;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.sudoitir.openbroker.BrokerDrivers;
import io.github.sudoitir.openbroker.BrokerException;
import io.github.sudoitir.openbroker.ClusterConnection;
import io.github.sudoitir.openbroker.NodeId;
import io.github.sudoitir.openbroker.Status;
import io.github.sudoitir.openbroker.messaging.BulkEnd;
import io.github.sudoitir.openbroker.messaging.BulkOutcome;
import io.github.sudoitir.openbroker.messaging.Count;
import io.github.sudoitir.openbroker.messaging.Disposition;
import io.github.sudoitir.openbroker.messaging.Message;
import io.github.sudoitir.openbroker.messaging.MessageAction;
import io.github.sudoitir.openbroker.messaging.MessageBody;
import io.github.sudoitir.openbroker.messaging.MessageHeaders;
import io.github.sudoitir.openbroker.messaging.OutboundMessage;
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
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

/** What a move with a maximum does where the broker's own bounded move goes past it or loses messages (ADR-0059). */
@Testcontainers
class ArtemisFirstMoveIT {

    @Container
    static final GenericContainer<?> BROKER = TestBroker.container();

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

    @Test
    void scheduledMessagesStayWhereTheyAre() {
        ResourceId source = queue(Map.of());
        ResourceId target = queue(Map.of());
        send(source, 3, 10, Optional.empty());
        send(source, 4, 10, Optional.of(Instant.now().plusSeconds(3600)));

        assertThat(connection
                        .messages()
                        .preview(source, Scope.whole(), Selection.first(5), new MessageAction.Move(target))
                        .messages())
                .isEqualTo(Count.exact(3));
        BulkOutcome outcome = move(source, target, 5);

        assertThat(outcome.done()).isEqualTo(3);
        assertThat(outcome.end()).isEqualTo(BulkEnd.SOURCE_EMPTY);
        assertThat(outcome.mayRepeat()).isFalse();
        assertThat(count(source, "ScheduledCount")).isEqualTo(4);
        assertThat(count(target, "MessageCount")).isEqualTo(3);
    }

    /** 2.33 finds no paged message by its id: the move then ends early and says so, and goes on when it is called again. */
    @Test
    void aPagedQueueNeverGivesMoreThanTheMaximum() {
        ResourceId source = queue(Map.of());
        ResourceId target = queue(Map.of());
        settings(
                source,
                "{\"maxSizeBytes\":50000,\"pageSizeBytes\":20000,\"maxReadPageBytes\":10000,"
                        + "\"maxReadPageMessages\":5,\"addressFullMessagePolicy\":\"PAGE\"}");
        send(source, 200, 2000, Optional.empty());

        long moved = 0;
        for (int call = 0; call < 40 && moved < 120; call++) {
            BulkOutcome outcome = move(source, target, 120 - moved);
            assertThat(outcome.end()).isIn(BulkEnd.COMPLETE, BulkEnd.PARTIAL);
            assertThat(outcome.end() == BulkEnd.PARTIAL)
                    .isEqualTo(!outcome.notDoneReason().isEmpty());
            moved += outcome.done();
            assertThat(count(target, "MessageCount")).isEqualTo(moved);
        }

        assertThat(moved).isPositive().isLessThanOrEqualTo(120);
        assertThat(count(source, "MessageCount")).isEqualTo(200 - moved);
        List<PropertyValue> taken = take(target, Integer.MAX_VALUE);
        for (int i = 0; i < taken.size(); i++) {
            assertThat(taken.get(i)).isEqualTo(PropertyValue.of(String.valueOf(i)));
        }
        assertThat(taken).hasSize((int) moved);
        assertThat(take(source, Integer.MAX_VALUE)).hasSize((int) (200 - moved));
    }

    /** The broker answers that it moved a message to each of these, and drops it, or keeps it from consumers. */
    @ParameterizedTest
    @CsvSource(
            delimiter = '|',
            value = {
                "|{\"maxSizeBytes\":30000,\"pageSizeBytes\":10000,\"addressFullMessagePolicy\":\"DROP\"}",
                "|{\"maxSizeBytes\":30000,\"pageSizeBytes\":10000,\"addressFullMessagePolicy\":\"FAIL\"}",
                "|{\"pageLimitMessages\":5,\"pageFullMessagePolicy\":\"DROP\"}",
                "artemis.ring_size=5|",
                "artemis.last_value=true|",
                "artemis.enabled=false|",
                "artemis.purge_on_no_consumers=true|"
            })
    void aTargetThatLosesMessagesIsRefusedBeforeAnyIsTaken(String attribute, String settings) {
        ResourceId source = queue(Map.of());
        ResourceId target = queue(attribute == null ? Map.of() : attribute(attribute));
        if (settings != null) {
            settings(target, settings);
        }
        send(source, 20, 2000, Optional.empty());

        assertThat(connection
                        .messages()
                        .preview(source, Scope.whole(), Selection.first(20), new MessageAction.Move(target))
                        .refused())
                .isTrue();
        assertThatThrownBy(() -> move(source, target, 20))
                .isInstanceOfSatisfying(
                        BrokerException.class, e -> assertThat(e.status()).isEqualTo(Status.FAILED_PRECONDITION));
        assertThat(take(source, Integer.MAX_VALUE)).hasSize(20);
    }

    @Test
    void aSourceThatKeepsWhatIsTakenIsRefused() {
        ResourceId source = queue(Map.of());
        ResourceId target = queue(Map.of());
        settings(source, "{\"defaultNonDestructive\":true}");
        send(source, 3, 10, Optional.empty());

        assertThatThrownBy(() -> move(source, target, 3))
                .isInstanceOfSatisfying(
                        BrokerException.class, e -> assertThat(e.status()).isEqualTo(Status.FAILED_PRECONDITION));
        assertThat(count(target, "MessageCount")).isZero();
    }

    @Test
    void whatAConsumerTakesMeanwhileIsNeverInBothQueues() throws Exception {
        ResourceId source = queue(Map.of());
        ResourceId target = queue(Map.of());
        send(source, 2000, 10, Optional.empty());

        List<PropertyValue> consumed = new ArrayList<>();
        Thread consumer = Thread.ofVirtual().start(() -> consumed.addAll(take(source, 500)));
        BulkOutcome outcome = move(source, target, 1200);
        consumer.join();

        List<PropertyValue> all = new ArrayList<>(consumed);
        List<PropertyValue> moved = take(target, Integer.MAX_VALUE);
        assertThat(moved).hasSize((int) outcome.done());
        assertThat(outcome.done()).isLessThanOrEqualTo(1200);
        all.addAll(moved);
        all.addAll(take(source, Integer.MAX_VALUE));
        assertThat(all).hasSize(2000);
        Set<PropertyValue> once = new HashSet<>(all);
        assertThat(once).hasSize(2000);
    }

    private static BulkOutcome move(ResourceId source, ResourceId target, long maximum) {
        return connection
                .messages()
                .bulk(source, Scope.whole(), Selection.first(maximum), new MessageAction.Move(target))
                .orThrow();
    }

    private static Map<String, Object> attribute(String text) {
        String[] parts = text.split("=");
        Object value = parts[1].matches("\\d+") ? (Object) Long.valueOf(parts[1]) : Boolean.valueOf(parts[1]);
        return Map.of(parts[0], value);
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

    private static long count(ResourceId queue, String attribute) {
        return jolokia()
                .single(JolokiaRequest.read(
                        ArtemisMBeans.queue(jolokia().brokerName(), queue.name(), queue.name(), "anycast"), attribute))
                .attribute(attribute)
                .asLong();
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
