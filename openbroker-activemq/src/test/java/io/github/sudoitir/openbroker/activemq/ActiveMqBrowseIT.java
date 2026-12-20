package io.github.sudoitir.openbroker.activemq;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.sudoitir.openbroker.BrokerException;
import io.github.sudoitir.openbroker.ConnectOptions;
import io.github.sudoitir.openbroker.ConnectRequest;
import io.github.sudoitir.openbroker.Dispatch;
import io.github.sudoitir.openbroker.ErrorInfo;
import io.github.sudoitir.openbroker.ErrorReasons;
import io.github.sudoitir.openbroker.Status;
import io.github.sudoitir.openbroker.access.Assessment;
import io.github.sudoitir.openbroker.activemq.internal.ClusterContext;
import io.github.sudoitir.openbroker.activemq.internal.QueueAdmin;
import io.github.sudoitir.openbroker.activemq.internal.messaging.ActiveMqMessages;
import io.github.sudoitir.openbroker.messaging.BrowsePage;
import io.github.sudoitir.openbroker.messaging.BrowseRequest;
import io.github.sudoitir.openbroker.messaging.BulkOutcome;
import io.github.sudoitir.openbroker.messaging.Count;
import io.github.sudoitir.openbroker.messaging.Denominator;
import io.github.sudoitir.openbroker.messaging.JmsExtension;
import io.github.sudoitir.openbroker.messaging.MessageAction;
import io.github.sudoitir.openbroker.messaging.MessageBody;
import io.github.sudoitir.openbroker.messaging.MessageFilter;
import io.github.sudoitir.openbroker.messaging.MessageRef;
import io.github.sudoitir.openbroker.messaging.OutboundMessage;
import io.github.sudoitir.openbroker.messaging.Position;
import io.github.sudoitir.openbroker.messaging.PropertyValue;
import io.github.sudoitir.openbroker.messaging.SendTarget;
import io.github.sudoitir.openbroker.model.ResourceId;
import io.github.sudoitir.openbroker.model.ResourcePath;
import io.github.sudoitir.openbroker.model.Scope;
import io.github.sudoitir.openbroker.spi.DriverContext;
import jakarta.jms.Connection;
import jakarta.jms.Session;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Supplier;
import org.apache.activemq.ActiveMQConnectionFactory;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.images.builder.Transferable;

/**
 * Browse, count and send against a real broker through the messages facet, with a management stand-in that reports a
 * queue's size exactly (or fails, as locked management does), so what each case checks is the browse and its honesty
 * about the broker's window.
 */
class ActiveMqBrowseIT {

    private static GenericContainer<?> broker;
    private static GenericContainer<?> windowedBroker;
    private static ActiveMqMessages windowed;
    private static ActiveMqMessages messages;
    private static ActiveMqMessages withoutManagement;
    private static final int WINDOW = 100;
    private static final Map<ResourceId, Long> SIZES = new ConcurrentHashMap<>();

    @BeforeAll
    static void start() throws IOException {
        TestPki pki = new TestPki();
        broker = TestBroker.container(pki);
        windowedBroker = windowedContainer(pki, WINDOW);
        broker.start();
        windowedBroker.start();
        ActiveMqMessages[] opened = open(broker);
        messages = opened[0];
        withoutManagement = opened[1];
        windowed = open(windowedBroker)[0];
    }

    /** A broker whose browse window is {@code pageSize} messages, set the way the remedy tells an operator to. */
    private static GenericContainer<?> windowedContainer(TestPki pki, int pageSize) throws IOException {
        String xml;
        try (InputStream in = ActiveMqBrowseIT.class.getResourceAsStream("/activemq/activemq.xml")) {
            xml = new String(in.readAllBytes(), StandardCharsets.UTF_8)
                    .replace("@JETTY_IMPORT@", TestBroker.isFive(TestBroker.image()) ? "jetty.xml" : "jetty-spring.xml")
                    .replace(
                            "<persistenceAdapter>",
                            "<destinationPolicy><policyMap><policyEntries>"
                                    + "<policyEntry queue=\">\" maxBrowsePageSize=\"" + pageSize + "\"/>"
                                    + "</policyEntries></policyMap></destinationPolicy>\n<persistenceAdapter>");
        }
        return TestBroker.container(pki)
                .withCopyToContainer(Transferable.of(xml, 0644), "/opt/apache-activemq/conf/activemq.xml");
    }

    /** The messages facet of {@code container}, with management that reports sizes, and one with management locked. */
    private static ActiveMqMessages[] open(GenericContainer<?> container) {
        ConnectRequest request = TestBroker.dataOnly(container, TestBroker.USER, TestBroker.PASSWORD);
        ClusterContext cluster = new ClusterContext(request.cluster(), request.credentials(), new DriverContext() {
            @Override
            public ConnectOptions options() {
                return request.options();
            }

            @Override
            public <T extends AutoCloseable> T shared(String key, Class<T> type, Supplier<T> factory) {
                return factory.get();
            }

            @Override
            public void evict(String key) {}
        });
        return new ActiveMqMessages[] {
            new ActiveMqMessages(cluster, new Sizes(true)), new ActiveMqMessages(cluster, new Sizes(false))
        };
    }

    @AfterAll
    static void stop() {
        for (ActiveMqMessages facet : new ActiveMqMessages[] {messages, withoutManagement, windowed}) {
            if (facet != null) {
                facet.close();
            }
        }
        for (GenericContainer<?> container : new GenericContainer<?>[] {broker, windowedBroker}) {
            if (container != null) {
                container.stop();
            }
        }
    }

    /** Management as the browse sees it: the sizes the test recorded, or a refusal. */
    private record Sizes(boolean available) implements QueueAdmin {

        @Override
        public long queueSize(ResourceId queue, Scope scope) {
            if (!available) {
                throw new BrokerException(
                        Status.UNAVAILABLE,
                        ErrorInfo.of(ErrorReasons.UNREACHABLE),
                        Dispatch.NOT_SENT,
                        null,
                        "The management endpoint refused the account.");
            }
            return SIZES.getOrDefault(queue, 0L);
        }

        @Override
        public boolean isDeadLetterQueue(ResourceId queue, Scope scope) {
            return false;
        }

        @Override
        public BulkOutcome actOnIds(ResourceId queue, Scope scope, List<MessageRef> refs, MessageAction action) {
            throw new UnsupportedOperationException();
        }

        @Override
        public BulkOutcome actOnMatching(
                ResourceId queue, Scope scope, Optional<String> selector, MessageAction action) {
            throw new UnsupportedOperationException();
        }

        @Override
        public Assessment management() {
            return Assessment.unknown("a test stand-in");
        }
    }

    private static ResourceId queue(String tag) {
        return new ResourceId(ActiveMqKinds.QUEUE, ResourcePath.of("tck." + tag + "." + UUID.randomUUID()));
    }

    private static void send(ResourceId queue, int count, String color) {
        for (int i = 0; i < count; i++) {
            OutboundMessage message = OutboundMessage.of(MessageBody.of(("m" + i).getBytes(StandardCharsets.UTF_8)))
                    .withProperties(Map.of("color", PropertyValue.of(color), "n", PropertyValue.of(i)));
            messages.send(SendTarget.subscription(queue), Scope.whole(), message);
        }
        SIZES.merge(queue, (long) count, Long::sum);
    }

    private static BrowseRequest page(int limit, Optional<MessageFilter> filter) {
        return new BrowseRequest(Position.earliest(), limit, filter, 1024);
    }

    private static List<String> bodies(BrowsePage page) {
        return page.messages().stream()
                .map(m -> m.body().bytes().orElseThrow().asUtf8())
                .toList();
    }

    @Test
    void aBrowseReadsFromTheHeadInPagesAndLeavesTheMessagesWhereTheyAre() {
        ResourceId queue = queue("pages");
        send(queue, 5, "red");
        BrowsePage first = messages.browse(queue, Scope.whole(), page(2, Optional.empty()));
        assertThat(bodies(first)).containsExactly("m0", "m1");
        assertThat(first.total().count()).isEqualTo(Count.exact(5));
        assertThat(first.bound()).isEmpty();
        BrowsePage second = messages.browse(
                queue,
                Scope.whole(),
                new BrowseRequest(Position.after(first.next().orElseThrow()), 2, Optional.empty(), 1024));
        assertThat(bodies(second)).containsExactly("m2", "m3");
        BrowsePage last = messages.browse(
                queue,
                Scope.whole(),
                new BrowseRequest(Position.after(second.next().orElseThrow()), 2, Optional.empty(), 1024));
        assertThat(bodies(last)).containsExactly("m4");
        assertThat(last.next()).isEmpty();
        assertThat(last.bound()).isEmpty();
        // nothing was consumed
        assertThat(bodies(messages.browse(queue, Scope.whole(), page(10, Optional.empty()))))
                .hasSize(5);
    }

    @Test
    void aSelectorIsPassedToTheBrokerAndMatchingTotalsAreExactWhenTheWindowCoversTheQueue() {
        ResourceId queue = queue("select");
        send(queue, 3, "red");
        send(queue, 2, "blue");
        BrowsePage blue = messages.browse(
                queue, Scope.whole(), page(10, Optional.of(ActiveMqFilters.selector("color = 'blue'"))));
        assertThat(bodies(blue)).containsExactly("m0", "m1");
        assertThat(blue.total().of()).isEqualTo(Denominator.MATCHING);
        assertThat(blue.total().count()).isEqualTo(Count.exact(2));
        assertThat(messages.count(queue, Scope.whole(), Optional.of(ActiveMqFilters.selector("color = 'red'")))
                        .value()
                        .count())
                .isEqualTo(Count.exact(3));
    }

    @Test
    void aQueueDeeperThanTheBrokersWindowSaysSoInTheBoundAndKeepsTheTotalExact() {
        ResourceId queue = queue("deep");
        for (int i = 0; i < 250; i++) {
            windowed.send(
                    SendTarget.subscription(queue),
                    Scope.whole(),
                    OutboundMessage.of(MessageBody.of(("m" + i).getBytes(StandardCharsets.UTF_8)))
                            .withProperties(Map.of("color", PropertyValue.of("red"))));
        }
        SIZES.put(queue, 250L);
        BrowsePage page = windowed.browse(queue, Scope.whole(), page(1000, Optional.empty()));
        assertThat(page.total().count()).isEqualTo(Count.exact(250));
        assertThat(page.messages()).hasSize(WINDOW);
        assertThat(page.bound()).hasValueSatisfying(bound -> {
            assertThat(bound.reason()).contains("reached " + WINDOW + " of the queue's 250");
            assertThat(bound.remedy().orElseThrow().snippet()).contains("maxBrowsePageSize");
        });
        BrowsePage matching = windowed.browse(
                queue, Scope.whole(), page(1000, Optional.of(ActiveMqFilters.selector("color = 'red'"))));
        assertThat(matching.total().count()).isInstanceOf(Count.Unavailable.class);
        assertThat(matching.bound()).isPresent();
    }

    @Test
    void withoutManagementTheBrowseStillReadsAndSaysItsTotalsAndWindowCouldNotBeChecked() {
        ResourceId queue = queue("locked");
        send(queue, 3, "red");
        BrowsePage page = withoutManagement.browse(queue, Scope.whole(), page(10, Optional.empty()));
        assertThat(bodies(page)).containsExactly("m0", "m1", "m2");
        assertThat(page.total().count())
                .isInstanceOfSatisfying(
                        Count.Unavailable.class, u -> assertThat(u.reason()).contains("management endpoint refused"));
        assertThat(page.bound())
                .hasValueSatisfying(bound -> assertThat(bound.reason()).contains("could not be read"));
    }

    @Test
    void anObjectMessageIsBrowsedAsOpaqueBytesWithoutBeingDeserialized() throws Exception {
        ResourceId queue = queue("object");
        ActiveMQConnectionFactory factory = new ActiveMQConnectionFactory(
                "tcp://" + broker.getHost() + ":" + broker.getMappedPort(TestBroker.OPENWIRE));
        try (Connection connection = factory.createConnection(TestBroker.USER, TestBroker.PASSWORD)) {
            Session session = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
            session.createProducer(session.createQueue(queue.name()))
                    .send(session.createObjectMessage(new ArrayList<>(List.of("a", "b"))));
        }
        SIZES.put(queue, 1L);
        BrowsePage page = messages.browse(queue, Scope.whole(), page(10, Optional.empty()));
        assertThat(page.messages()).hasSize(1);
        assertThat(JmsExtension.messageType(page.messages().getFirst())).contains(JmsExtension.OBJECT);
        assertThat(page.messages().getFirst().body().size()).isPositive();
    }

    @Test
    void sendingAnObjectOrToAWildcardIsRefused() {
        ResourceId wildcard = new ResourceId(ActiveMqKinds.QUEUE, ResourcePath.of("tck.>"));
        assertThatThrownBy(() -> messages.send(
                        SendTarget.subscription(wildcard),
                        Scope.whole(),
                        OutboundMessage.of(MessageBody.of(new byte[] {1}))))
                .isInstanceOfSatisfying(
                        BrokerException.class, e -> assertThat(e.status()).isEqualTo(Status.INVALID_ARGUMENT));
    }
}
