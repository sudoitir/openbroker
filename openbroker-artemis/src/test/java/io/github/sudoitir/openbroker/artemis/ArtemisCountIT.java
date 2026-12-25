package io.github.sudoitir.openbroker.artemis;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.sudoitir.openbroker.BrokerDrivers;
import io.github.sudoitir.openbroker.ClusterConnection;
import io.github.sudoitir.openbroker.Partial;
import io.github.sudoitir.openbroker.Status;
import io.github.sudoitir.openbroker.messaging.BrowsePage;
import io.github.sudoitir.openbroker.messaging.BrowseRequest;
import io.github.sudoitir.openbroker.messaging.Count;
import io.github.sudoitir.openbroker.messaging.Message;
import io.github.sudoitir.openbroker.messaging.MessageAction;
import io.github.sudoitir.openbroker.messaging.MessageBody;
import io.github.sudoitir.openbroker.messaging.MessageField;
import io.github.sudoitir.openbroker.messaging.MessageFilter;
import io.github.sudoitir.openbroker.messaging.MessageHeaders;
import io.github.sudoitir.openbroker.messaging.OutboundMessage;
import io.github.sudoitir.openbroker.messaging.Position;
import io.github.sudoitir.openbroker.messaging.PropertyValue;
import io.github.sudoitir.openbroker.messaging.Selection;
import io.github.sudoitir.openbroker.messaging.SendTarget;
import io.github.sudoitir.openbroker.messaging.Sender;
import io.github.sudoitir.openbroker.messaging.SenderOptions;
import io.github.sudoitir.openbroker.model.Attributes;
import io.github.sudoitir.openbroker.model.ResourceId;
import io.github.sudoitir.openbroker.model.Scope;
import io.github.sudoitir.openbroker.operation.Operation;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

/** Up to 2.44 the broker counts what matches among the first 200 messages of a queue only. */
@Testcontainers
class ArtemisCountIT {

    @Container
    static final GenericContainer<?> BROKER = TestBroker.container();

    private static BrokerDrivers drivers;
    private static ClusterConnection connection;
    /** 240 blue messages, and behind them 60 red ones. */
    private static ResourceId queue;

    @BeforeAll
    static void fill() {
        drivers = BrokerDrivers.of(List.of(new ArtemisDriver()));
        connection = drivers.connect(TestBroker.request(BROKER, TestBroker.USER, TestBroker.PASSWORD));
        queue = queue("tck.count");
        try (Sender sender = connection
                .transport()
                .orElseThrow()
                .sender(SendTarget.subscription(queue), Scope.whole(), SenderOptions.defaults())) {
            for (int i = 0; i < 300; i++) {
                sender.send(new OutboundMessage(
                        MessageHeaders.builder().build(),
                        Map.of("colour", PropertyValue.of(i < 240 ? "blue" : "red")),
                        MessageBody.of(new byte[10]),
                        Map.of()));
            }
        }
    }

    @AfterAll
    static void close() {
        drivers.close();
    }

    @ParameterizedTest
    @CsvSource({"colour = 'red',60", "colour = 'blue',240", "colour IS NOT NULL,300", "colour = 'green',0"})
    void whatMatchesIsCountedInTheWholeQueue(String selector, long matching) {
        assertThat(connection
                        .messages()
                        .count(queue, Scope.whole(), Optional.of(filter(selector)))
                        .orThrow()
                        .count())
                .isEqualTo(Count.exact(matching));
    }

    @Test
    void groupsAreRightOrNotGiven() {
        Partial<Map<String, Long>> groups =
                connection.messages().countBy(queue, Scope.whole(), MessageField.property("colour"));

        if (groups.isComplete()) {
            assertThat(groups.value()).isEqualTo(Map.of("blue", 240L, "red", 60L));
        } else {
            assertThat(groups.failures().values())
                    .allSatisfy(e -> assertThat(e.status()).isEqualTo(Status.UNIMPLEMENTED));
        }
    }

    @Test
    void everyMessageThatMatchesIsBrowsed() {
        List<Message> found = new ArrayList<>();
        Position from = Position.earliest();
        while (true) {
            BrowsePage page = connection
                    .messages()
                    .browse(
                            queue,
                            Scope.whole(),
                            new BrowseRequest(from, 25, Optional.of(filter("colour = 'red'")), 1024));
            found.addAll(page.messages());
            if (page.next().isEmpty()) {
                break;
            }
            from = Position.after(page.next().get());
        }

        assertThat(found).hasSize(60);
    }

    @Test
    void aPreviewCountsWhatMatchesInTheWholeQueue() {
        Selection red = new Selection.ByFilter(filter("colour = 'red'"), Optional.empty(), OptionalLong.of(1_000));

        assertThat(connection
                        .messages()
                        .preview(queue, Scope.whole(), red, new MessageAction.Move(queue("tck.count.target")))
                        .messages())
                .isEqualTo(Count.exact(60));
    }

    private static MessageFilter filter(String selector) {
        return new MessageFilter("artemis.selector", selector);
    }

    private static ResourceId queue(String name) {
        ResourceId id = ResourceId.of(ArtemisKinds.QUEUE.value(), name);
        connection
                .operations()
                .execute(id, new Operation.Create(Attributes.builder().build()), Scope.whole())
                .orThrow();
        return id;
    }
}
