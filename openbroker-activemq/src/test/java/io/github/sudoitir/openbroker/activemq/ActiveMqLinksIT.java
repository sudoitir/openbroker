package io.github.sudoitir.openbroker.activemq;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.sudoitir.openbroker.BrokerDrivers;
import io.github.sudoitir.openbroker.BrokerException;
import io.github.sudoitir.openbroker.ClusterConnection;
import io.github.sudoitir.openbroker.Status;
import io.github.sudoitir.openbroker.messaging.Backoff;
import io.github.sudoitir.openbroker.messaging.Disposition;
import io.github.sudoitir.openbroker.messaging.FlowControl;
import io.github.sudoitir.openbroker.messaging.Guarantee;
import io.github.sudoitir.openbroker.messaging.Message;
import io.github.sudoitir.openbroker.messaging.MessageBody;
import io.github.sudoitir.openbroker.messaging.OutboundMessage;
import io.github.sudoitir.openbroker.messaging.ProcessorOptions;
import io.github.sudoitir.openbroker.messaging.PropertyValue;
import io.github.sudoitir.openbroker.messaging.Receiver;
import io.github.sudoitir.openbroker.messaging.ReceiverOptions;
import io.github.sudoitir.openbroker.messaging.RetryPolicy;
import io.github.sudoitir.openbroker.messaging.SendTarget;
import io.github.sudoitir.openbroker.messaging.Sender;
import io.github.sudoitir.openbroker.messaging.SenderOptions;
import io.github.sudoitir.openbroker.messaging.Transport;
import io.github.sudoitir.openbroker.model.ResourceId;
import io.github.sudoitir.openbroker.model.ResourcePath;
import io.github.sudoitir.openbroker.model.Scope;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;

/**
 * The OpenWire transport against a real broker, with no management endpoint declared: queues come into being on first
 * use, so these cases need nothing of the management plane. They hold the semantics the TCK also asks of a driver, one
 * by one, so a failure names the setting that broke.
 */
class ActiveMqLinksIT {

    private static final Duration WAIT = Duration.ofSeconds(15);

    private static GenericContainer<?> broker;
    private static BrokerDrivers drivers;
    private static ClusterConnection connection;
    private static Transport transport;

    @BeforeAll
    static void start() {
        broker = TestBroker.container(new TestPki());
        broker.start();
        drivers = BrokerDrivers.of(List.of(new ActiveMqDriver()));
        connection = drivers.connect(TestBroker.dataOnly(broker, TestBroker.USER, TestBroker.PASSWORD));
        transport = connection.transport().orElseThrow();
    }

    @AfterAll
    static void stop() {
        if (connection != null) {
            connection.close();
        }
        if (drivers != null) {
            drivers.close();
        }
        if (broker != null) {
            broker.stop();
        }
    }

    private static ResourceId queue(String tag) {
        return new ResourceId(ActiveMqKinds.QUEUE, ResourcePath.of("tck." + tag + "." + UUID.randomUUID()));
    }

    private static OutboundMessage text(String text) {
        return OutboundMessage.of(MessageBody.of(text.getBytes(StandardCharsets.UTF_8)));
    }

    private static void send(ResourceId queue, String... texts) {
        for (String text : texts) {
            connection.messages().send(SendTarget.subscription(queue), Scope.whole(), text(text));
        }
    }

    private static List<Message> receive(Receiver receiver, int count, Duration timeout) {
        List<Message> out = new ArrayList<>();
        long until = System.nanoTime() + timeout.toNanos();
        while (out.size() < count && System.nanoTime() < until) {
            out.addAll(receiver.receive(count - out.size(), Duration.ofMillis(500)));
        }
        return out;
    }

    private static String body(Message message) {
        return message.body().bytes().orElseThrow().asUtf8();
    }

    @Test
    void messagesSentAreReceivedAndAcceptedOnce() {
        ResourceId queue = queue("accept");
        try (Sender sender =
                transport.sender(SendTarget.subscription(queue), Scope.whole(), SenderOptions.defaults())) {
            sender.send(text("a"));
            sender.send(text("b"));
            sender.send(text("c"));
        }
        try (Receiver receiver = transport.receiver(queue, Scope.whole(), ReceiverOptions.consume())) {
            List<Message> got = receive(receiver, 3, WAIT);
            assertThat(got).extracting(ActiveMqLinksIT::body).containsExactly("a", "b", "c");
            got.forEach(m -> receiver.settle(m, Disposition.accept()));
            assertThat(receiver.receive(1, Duration.ofMillis(500))).isEmpty();
        }
    }

    @Test
    void anUnsettledMessageIsDeliveredAgainAfterTheReceiverCloses() {
        ResourceId queue = queue("unsettled");
        send(queue, "x");
        try (Receiver receiver = transport.receiver(queue, Scope.whole(), ReceiverOptions.consume())) {
            assertThat(receive(receiver, 1, WAIT)).hasSize(1);
        }
        try (Receiver receiver = transport.receiver(queue, Scope.whole(), ReceiverOptions.consume())) {
            List<Message> again = receive(receiver, 1, WAIT);
            assertThat(again).hasSize(1);
            assertThat(again.getFirst().headers().deliveryCount().orElse(1)).isGreaterThanOrEqualTo(2);
            receiver.settle(again.getFirst(), Disposition.accept());
        }
    }

    /** A settle that fails because the session is gone frees its place, or a receiver of one message stops for good. */
    @Test
    void aReceiverOfOneMessageGoesOnAfterASettleThatFoundTheSessionGone() throws Exception {
        ResourceId queue = queue("session-gone");
        send(queue, "x");
        ReceiverOptions one = ReceiverOptions.consume().withFlow(new FlowControl(1, 0, 0));
        try (Receiver receiver = transport.receiver(queue, Scope.whole(), one)) {
            Message first = receive(receiver, 1, WAIT).getFirst();
            breakUnnoticed(receiver);
            assertThatThrownBy(() -> receiver.settle(first, Disposition.accept()))
                    .isInstanceOfSatisfying(
                            BrokerException.class, e -> assertThat(e.status()).isEqualTo(Status.UNAVAILABLE));

            List<Message> again = receive(receiver, 1, WAIT);
            assertThat(again).extracting(ActiveMqLinksIT::body).containsExactly("x");
            receiver.settle(again.getFirst(), Disposition.accept());
        }
    }

    /**
     * Closes the session under the receiver, which does not notice: the state between a connection that broke and the
     * driver hearing of it.
     */
    private static void breakUnnoticed(Receiver receiver) throws Exception {
        Field core = receiver.getClass().getDeclaredField("core");
        core.setAccessible(true);
        Object link = core.get(receiver);
        Method current = link.getClass().getDeclaredMethod("tryCurrent");
        current.setAccessible(true);
        Object attached = ((Optional<?>) current.invoke(link)).orElseThrow();
        Method session = attached.getClass().getDeclaredMethod("session");
        session.setAccessible(true);
        ((AutoCloseable) session.invoke(attached)).close();
    }

    /** A delayed message keeps its place, so a receiver of one message is given no other meanwhile. */
    @Test
    void aDelayedMessageKeepsItsPlace() {
        ResourceId queue = queue("delay-place");
        send(queue, "x", "y");
        ReceiverOptions one = ReceiverOptions.consume().withFlow(new FlowControl(1, 0, 0));
        try (Receiver receiver = transport.receiver(queue, Scope.whole(), one)) {
            Message first = receive(receiver, 1, WAIT).getFirst();
            receiver.settle(first, new Disposition.Release(Optional.of(Duration.ofSeconds(3)), false));

            assertThat(receiver.receive(1, Duration.ofSeconds(1))).isEmpty();
            assertThat(receive(receiver, 1, WAIT))
                    .extracting(ActiveMqLinksIT::body)
                    .containsExactly("x");
        }
    }

    /** A rejected message that its dead-letter target refuses is handed back, and the processor goes on. */
    @Test
    void aProcessorGoesOnWhenTheDeadLetterTargetRefuses() throws Exception {
        ResourceId queue = queue("dead-refused");
        send(queue, "x");
        ResourceId denied = new ResourceId(ActiveMqKinds.QUEUE, ResourcePath.of("tck.denied.x.dead"));
        ProcessorOptions options = ProcessorOptions.defaults()
                .withRetry(RetryPolicy.system().withDeadLetter(SendTarget.subscription(denied)));
        AtomicInteger calls = new AtomicInteger();
        try (ClusterConnection restricted = drivers.connect(
                        TestBroker.dataOnly(broker, TestBroker.RESTRICTED_USER, TestBroker.RESTRICTED_PASSWORD));
                var processor = restricted.transport().orElseThrow().process(queue, Scope.whole(), options, ctx -> {
                    calls.incrementAndGet();
                    return new Disposition.Reject(Optional.of("unusable"));
                })) {
            long until = System.nanoTime() + WAIT.toNanos();
            while (calls.get() < 2 && System.nanoTime() < until) {
                Thread.sleep(50);
            }
            assertThat(calls).hasValueGreaterThanOrEqualTo(2);
        }
    }

    @Test
    void anAtMostOnceMessageIsNeverDeliveredAgain() {
        ResourceId queue = queue("amo");
        send(queue, "x");
        ReceiverOptions options = ReceiverOptions.consume().withGuarantee(Guarantee.AT_MOST_ONCE);
        try (Receiver receiver = transport.receiver(queue, Scope.whole(), options)) {
            assertThat(receive(receiver, 1, WAIT)).hasSize(1);
        }
        try (Receiver receiver = transport.receiver(queue, Scope.whole(), options)) {
            assertThat(receiver.receive(1, Duration.ofSeconds(1))).isEmpty();
        }
    }

    @Test
    void aReleaseHandsTheMessageBackAndItCountsADelivery() {
        ResourceId queue = queue("release");
        send(queue, "x");
        try (Receiver receiver = transport.receiver(queue, Scope.whole(), ReceiverOptions.consume())) {
            Message first = receive(receiver, 1, WAIT).getFirst();
            int before = first.headers().deliveryCount().orElse(1);
            receiver.settle(first, new Disposition.Release(Optional.empty(), false));
            Message again = receive(receiver, 1, WAIT).getFirst();
            assertThat(again.headers().deliveryCount().orElse(1)).isGreaterThan(before);
            receiver.settle(again, Disposition.accept());
        }
    }

    @Test
    void aDelayedReleaseIsHiddenUntilDue() {
        ResourceId queue = queue("delay");
        send(queue, "x");
        Duration delay = Duration.ofSeconds(2);
        try (Receiver receiver = transport.receiver(queue, Scope.whole(), ReceiverOptions.consume())) {
            Message first = receive(receiver, 1, WAIT).getFirst();
            long released = System.nanoTime();
            receiver.settle(first, new Disposition.Release(Optional.of(delay), false));
            assertThat(receiver.receive(1, Duration.ofMillis(1000))).isEmpty();
            Message again = receive(receiver, 1, WAIT).getFirst();
            assertThat(Duration.ofNanos(System.nanoTime() - released)).isGreaterThanOrEqualTo(delay.minusMillis(100));
            receiver.settle(again, Disposition.accept());
        }
    }

    @Test
    void aTransactedSendIsInvisibleUntilCommitted() {
        ResourceId queue = queue("tx-send");
        SenderOptions sending = SenderOptions.defaults().withGuarantee(Guarantee.TRANSACTED);
        try (Sender sender = transport.sender(SendTarget.subscription(queue), Scope.whole(), sending);
                Receiver probe = transport.receiver(queue, Scope.whole(), ReceiverOptions.consume())) {
            sender.send(text("t"));
            assertThat(probe.receive(1, Duration.ofMillis(800))).isEmpty();
            sender.commit();
            assertThat(receive(probe, 1, WAIT)).hasSize(1);
        }
    }

    @Test
    void aTransactedReceiverRollbackRedeliversAndACommitRemoves() {
        ResourceId queue = queue("tx-receive");
        send(queue, "t");
        ReceiverOptions tx = ReceiverOptions.consume().withGuarantee(Guarantee.TRANSACTED);
        try (Receiver receiver = transport.receiver(queue, Scope.whole(), tx)) {
            assertThat(receive(receiver, 1, WAIT)).hasSize(1);
            receiver.rollback();
            List<Message> again = receive(receiver, 1, WAIT);
            assertThat(again).hasSize(1);
            receiver.settle(again.getFirst(), Disposition.accept());
            receiver.commit();
        }
        try (Receiver probe = transport.receiver(queue, Scope.whole(), ReceiverOptions.consume())) {
            assertThat(probe.receive(1, Duration.ofSeconds(1))).isEmpty();
        }
    }

    @Test
    void aRejectWithoutATargetIsPoisonedSoTheBrokerDeadLettersIt() {
        ResourceId queue = queue("poison");
        String tag = UUID.randomUUID().toString();
        connection
                .messages()
                .send(
                        SendTarget.subscription(queue),
                        Scope.whole(),
                        text("bad").withProperties(Map.of("tag", PropertyValue.of(tag))));
        try (Receiver receiver = transport.receiver(queue, Scope.whole(), ReceiverOptions.consume())) {
            Message message = receive(receiver, 1, WAIT).getFirst();
            receiver.settle(message, new Disposition.Reject(Optional.of("nope")));
            assertThat(receiver.receive(1, Duration.ofMillis(800))).isEmpty();
        }
        ResourceId dlq = new ResourceId(ActiveMqKinds.QUEUE, ResourcePath.of("ActiveMQ.DLQ"));
        ReceiverOptions onlyMine = ReceiverOptions.browse(Optional.of(ActiveMqFilters.selector("tag = '" + tag + "'")));
        try (Receiver receiver = transport.receiver(dlq, Scope.whole(), onlyMine)) {
            assertThat(receive(receiver, 1, WAIT))
                    .extracting(ActiveMqLinksIT::body)
                    .containsExactly("bad");
        }
    }

    @Test
    void aProcessorDeadLettersToItsTargetAfterTheLastAttemptWithTheReason() {
        ResourceId queue = queue("retry");
        ResourceId dead = queue("retry-dead");
        send(queue, "m");
        AtomicInteger calls = new AtomicInteger();
        ProcessorOptions options = ProcessorOptions.defaults()
                .withRetry(RetryPolicy.managed(3, new Backoff(Duration.ofMillis(200), 1.0, Duration.ofMillis(200), 0.0))
                        .withDeadLetter(SendTarget.subscription(dead)));
        try (var processor = transport.process(queue, Scope.whole(), options, ctx -> {
                    calls.incrementAndGet();
                    throw new IllegalStateException("fail");
                });
                Receiver receiver = transport.receiver(dead, Scope.whole(), ReceiverOptions.consume())) {
            List<Message> got = receive(receiver, 1, WAIT);
            assertThat(got).hasSize(1);
            assertThat(got.getFirst().properties()).containsKey("openbroker.dead_letter_reason");
            assertThat(calls).hasValue(3);
        }
    }

    @Test
    void aWildcardNameIsRefusedBeforeItReachesTheBroker() {
        ResourceId wildcard = new ResourceId(ActiveMqKinds.QUEUE, ResourcePath.of("tck.>"));
        assertThatThrownBy(() -> transport.receiver(wildcard, Scope.whole(), ReceiverOptions.consume()))
                .isInstanceOfSatisfying(
                        BrokerException.class, e -> assertThat(e.status()).isEqualTo(Status.INVALID_ARGUMENT));
    }
}
