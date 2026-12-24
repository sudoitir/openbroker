package io.github.sudoitir.openbroker.rabbitmq.messaging;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assumptions.assumeThat;

import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import com.rabbitmq.client.Delivery;
import io.github.sudoitir.openbroker.BrokerException;
import io.github.sudoitir.openbroker.ConnectOptions;
import io.github.sudoitir.openbroker.CredentialSource;
import io.github.sudoitir.openbroker.Deadline;
import io.github.sudoitir.openbroker.ErrorReasons;
import io.github.sudoitir.openbroker.Status;
import io.github.sudoitir.openbroker.messaging.Count;
import io.github.sudoitir.openbroker.messaging.Message;
import io.github.sudoitir.openbroker.messaging.MessageAction;
import io.github.sudoitir.openbroker.messaging.MessagePart;
import io.github.sudoitir.openbroker.messaging.PeekEffect;
import io.github.sudoitir.openbroker.messaging.PeekRequest;
import io.github.sudoitir.openbroker.messaging.PeekResult;
import io.github.sudoitir.openbroker.messaging.Selection;
import io.github.sudoitir.openbroker.model.ResourceId;
import io.github.sudoitir.openbroker.model.Scope;
import io.github.sudoitir.openbroker.rabbitmq.RabbitMq;
import io.github.sudoitir.openbroker.rabbitmq.RabbitMqTestCluster;
import io.github.sudoitir.openbroker.rabbitmq.admin.RabbitMqCluster;
import io.github.sudoitir.openbroker.rabbitmq.amqp.AmqpConnections;
import io.github.sudoitir.openbroker.rabbitmq.amqp.PooledAmqpConnections;
import io.github.sudoitir.openbroker.spi.DriverContext;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import java.util.stream.IntStream;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * A peek against a real cluster: what it leaves in the queue, counted by receiving. What a quorum queue does to a
 * message that comes back differs by release, so some cases ask which one this is.
 */
class QueuePeekIT {

    private static final Duration WAIT = Duration.ofSeconds(60);
    private static final Duration QUIET = Duration.ofMillis(1500);
    private static final Set<PeekEffect> LIMIT_USED = Set.of(PeekEffect.DELIVERY_LIMIT_USED);
    private static final String QUORUM = "quorum";
    private static final String CLASSIC = "classic";
    private static final String LIMIT = "x-delivery-limit";

    private static RabbitMqCluster cluster;
    private static AmqpConnections connections;
    private static RabbitMqMessages messages;
    private static RabbitMq admin;
    private static Connection raw;

    private final List<String> queues = new ArrayList<>();

    @BeforeAll
    static void connect() throws Exception {
        RabbitMqTestCluster rabbit = RabbitMqTestCluster.shared();
        cluster = new RabbitMqCluster(
                rabbit.spec(), CredentialSource.of(rabbit.credentials()), new Context(ConnectOptions.defaults()));
        connections = new PooledAmqpConnections(cluster);
        messages = new RabbitMqMessages(cluster, connections);
        admin = RabbitMq.of(rabbit, 0);
        String[] address = rabbit.amqpAddress(0).split(":");
        ConnectionFactory factory = new ConnectionFactory();
        factory.setHost(address[0]);
        factory.setPort(Integer.parseInt(address[1]));
        factory.setUsername(RabbitMqTestCluster.ADMIN_USER);
        factory.setPassword(RabbitMqTestCluster.ADMIN_PASSWORD);
        raw = factory.newConnection("queue-peek-it");
    }

    @AfterAll
    static void close() throws Exception {
        messages.close();
        cluster.close();
        raw.close();
    }

    @AfterEach
    void deleteQueues() {
        queues.forEach(name -> admin.send("DELETE", "/api/queues/%2F/" + name, null));
    }

    /** Peeking many times loses nothing and keeps the order, wherever the driver asks for no consent. */
    @ParameterizedTest
    @ValueSource(strings = {CLASSIC, QUORUM})
    void peekingAgainAndAgainChangesNothingButTheMark(String type) throws Exception {
        // 4.2 counts every return, so there only a queue without a limit is peeked at without consent.
        String queue =
                queue(type, type.equals(QUORUM) && counts() && cluster.atLeast(4, 0) ? Map.of(LIMIT, -1) : Map.of());
        publish(queue, 30);

        for (int round = 0; round < 25; round++) {
            PeekResult peek = eventually(() -> peek(queue, type, 5), queue, 30);

            assertThat(peek.messages()).extracting(QueuePeekIT::body).containsExactly("0", "1", "2", "3", "4");
            assertThat(peek.behind()).isEqualTo(Count.estimate(25));
            assertThat(peek.effects()).containsExactlyInAnyOrderElementsOf(marks(type));
        }

        List<Delivery> left = receive(queue);
        assertThat(left).extracting(d -> new String(d.getBody())).containsExactlyElementsOf(ids(30));
        assertThat(left).extracting(d -> d.getEnvelope().isRedeliver()).startsWith(true, true, true, true, true, false);
    }

    @ParameterizedTest
    @ValueSource(strings = {CLASSIC, QUORUM})
    void aPeekShowsTheMessageAndCutsItsBody(String type) throws Exception {
        String queue = queue(type, Map.of());
        try (Channel channel = raw.createChannel()) {
            channel.basicPublish(
                    "",
                    queue,
                    new AMQP.BasicProperties.Builder()
                            .messageId("m-1")
                            .headers(Map.of("colour", "red"))
                            .build(),
                    "a long body".getBytes());
        }
        awaitReady(queue, 1);

        PeekResult peek = messages.peek(id(type, queue), Scope.whole(), new PeekRequest(3, 6, LIMIT_USED));

        assertThat(peek.behind()).isEqualTo(Count.estimate(0));
        Message message = peek.messages().getFirst();
        assertThat(peek.messages()).hasSize(1);
        assertThat(message.headers().id()).contains("m-1");
        assertThat(message.properties()).containsOnlyKeys("colour");
        assertThat(body(message)).isEqualTo("a long");
        assertThat(message.truncated()).contains(MessagePart.BODY);
        assertThat(message.extension("rabbitmq").raw("redelivered")).isNotEqualTo(Optional.of(true));
    }

    @Test
    void anEmptyQueueShowsNothingAndNothingHappened() {
        PeekResult peek = peek(queue(CLASSIC, Map.of()), CLASSIC, 5);

        assertThat(peek.messages()).isEmpty();
        assertThat(peek.effects()).isEmpty();
    }

    /** Where a peek is a delivery, it is refused until the caller accepts that, and then it does lose messages. */
    @Test
    void aPeekThatCountsNeedsConsentAndThenUsesTheLimitUp() throws Exception {
        String queue = queue(QUORUM, Map.of(LIMIT, 2));
        publish(queue, 3);
        if (!counts()) {
            for (int round = 0; round < 6; round++) {
                assertThat(peek(queue, QUORUM, 3).effects()).containsExactlyInAnyOrderElementsOf(marks(QUORUM));
            }
            assertThat(receive(queue)).hasSize(3);
            return;
        }

        assertThatThrownBy(() -> peek(queue, QUORUM, 3)).isInstanceOfSatisfying(BrokerException.class, e -> {
            assertThat(e.status()).isEqualTo(Status.FAILED_PRECONDITION);
            assertThat(e.reason()).isEqualTo(ErrorReasons.EFFECT_NOT_ACCEPTED);
            assertThat(e.info().metadata()).containsEntry(ErrorReasons.EFFECTS, "DELIVERY_LIMIT_USED");
        });

        for (int round = 0; round < 3; round++) {
            PeekResult peek = eventually(() -> peek(queue, QUORUM, 3, LIMIT_USED), queue, 3);
            assertThat(peek.messages()).hasSize(3);
            assertThat(peek.effects())
                    .containsExactlyInAnyOrder(
                            PeekEffect.REDELIVERED, PeekEffect.DELIVERY_COUNTED, PeekEffect.DELIVERY_LIMIT_USED);
        }
        assertThat(receive(queue)).as("over the limit of 2").isEmpty();
    }

    /** Management's statistics show a new policy only seconds later. */
    @Test
    void aLimitFromAPolicySetAMomentAgoIsSeen() throws Exception {
        String queue = queue(QUORUM, cluster.atLeast(4, 0) ? Map.of(LIMIT, -1) : Map.of());
        publish(queue, 3);
        assertThat(peek(queue, QUORUM, 1).effects()).containsExactlyInAnyOrderElementsOf(marks(QUORUM));
        awaitReady(queue, 3);
        String policy = "/api/policies/%2F/" + queue;
        Map<String, Object> limit = Map.of("delivery-limit", counts() ? 5 : 0);
        admin.send("PUT", policy, Map.of("pattern", "^" + queue + "$", "definition", limit, "apply-to", "queues"));
        try {
            assertThatThrownBy(() -> peek(queue, QUORUM, 1))
                    .isInstanceOfSatisfying(
                            BrokerException.class,
                            e -> assertThat(e.reason()).isEqualTo(ErrorReasons.EFFECT_NOT_ACCEPTED));
        } finally {
            admin.send("DELETE", policy, null);
        }
    }

    /** Before 4.0 a limit of -1 is not "none": the queue drops a message the first time it comes back. */
    @Test
    void aNegativeLimitIsRefusedAlwaysWhereItDropsAtOnce() throws Exception {
        assumeThat(cluster.atLeast(4, 0)).isFalse();
        String queue = queue(QUORUM, Map.of(LIMIT, -1));
        String target = queue(QUORUM, Map.of());
        publish(queue, 3);

        for (Set<PeekEffect> accepted : List.of(Set.<PeekEffect>of(), Set.of(PeekEffect.values()))) {
            assertThatThrownBy(() -> peek(queue, QUORUM, 1, accepted))
                    .isInstanceOfSatisfying(
                            BrokerException.class,
                            e -> assertThat(e.reason()).isEqualTo(ErrorReasons.PRECONDITION_FAILED));
        }
        // A move that is interrupted gives messages back too.
        assertThatThrownBy(() -> messages.bulk(
                                id(QUORUM, queue),
                                Scope.whole(),
                                Selection.first(3),
                                new MessageAction.Move(id(QUORUM, target)))
                        .orThrow())
                .isInstanceOfSatisfying(
                        BrokerException.class, e -> assertThat(e.reason()).isEqualTo(ErrorReasons.PRECONDITION_FAILED));
        assertThat(receive(queue)).hasSize(3).noneMatch(d -> d.getEnvelope().isRedeliver());
    }

    @Test
    void aRetryDelayThatHidesTheMessagesNeedsConsent() throws Exception {
        assumeThat(cluster.atLeast(4, 4)).isTrue();
        String queue = queue(
                QUORUM,
                Map.of("x-delayed-retry-type", "all", "x-delayed-retry-min", 4_000, "x-delayed-retry-max", 4_000));
        publish(queue, 3);

        assertThatThrownBy(() -> peek(queue, QUORUM, 3))
                .isInstanceOfSatisfying(
                        BrokerException.class,
                        e -> assertThat(e.info().metadata()).containsEntry(ErrorReasons.EFFECTS, "DELAYED"));
        PeekResult peek = peek(queue, QUORUM, 3, Set.of(PeekEffect.DELAYED));

        assertThat(peek.messages()).hasSize(3);
        assertThat(peek.effects())
                .containsExactlyInAnyOrder(PeekEffect.REDELIVERED, PeekEffect.DELIVERY_COUNTED, PeekEffect.DELAYED);
        assertThat(ready(queue)).isZero();
        awaitReady(queue, 3);
        assertThat(receive(queue)).hasSize(3);
    }

    /** With a single active consumer a quorum queue refuses a get, and a classic queue answers it as any other. */
    @ParameterizedTest
    @ValueSource(strings = {CLASSIC, QUORUM})
    void aSingleActiveConsumerStopsAPeekOnlyAtAQuorumQueue(String type) throws Exception {
        String queue = queue(type, Map.of("x-single-active-consumer", true));
        publish(queue, 2);

        if (type.equals(CLASSIC)) {
            assertThat(peek(queue, type, 1).messages()).hasSize(1);
            assertThat(receive(queue)).hasSize(2);
            return;
        }
        assertThatThrownBy(() -> peek(queue, type, 1, LIMIT_USED))
                .isInstanceOfSatisfying(
                        BrokerException.class, e -> assertThat(e.reason()).isEqualTo(ErrorReasons.HAS_CONSUMERS));
        assertThat(receive(queue)).hasSize(2).noneMatch(d -> d.getEnvelope().isRedeliver());
    }

    /** A stream answers a get with an error that closes the connection, which others use too. */
    @ParameterizedTest
    @ValueSource(strings = {CLASSIC, QUORUM})
    void aStreamNamedAsAQueueIsRefusedAndTheConnectionStays(String named) throws Exception {
        String stream = queue("stream", Map.of());
        String other = queue(CLASSIC, Map.of());
        publish(other, 1);
        peek(other, CLASSIC, 1);
        Connection shared = connections.connection("/", Deadline.after(WAIT, Clock.systemUTC()));

        assertThatThrownBy(() -> peek(stream, named, 1))
                .isInstanceOfSatisfying(
                        BrokerException.class, e -> assertThat(e.reason()).isEqualTo(ErrorReasons.PRECONDITION_FAILED));
        assertThat(shared.isOpen()).isTrue();
    }

    @Test
    void aMissingQueueIsNotFound() {
        assertThatThrownBy(() -> peek("no-such-" + UUID.randomUUID(), CLASSIC, 1))
                .isInstanceOfSatisfying(
                        BrokerException.class, e -> assertThat(e.status()).isEqualTo(Status.NOT_FOUND));
    }

    // ---- helpers -------------------------------------------------------------------------------

    /** Whether this release counts a message that a nack or a closing channel gives back. */
    private static boolean counts() {
        return !cluster.nackIsNotADelivery();
    }

    /** What every peek reports, and needs no consent for. */
    private static Set<PeekEffect> marks(String type) {
        return type.equals(QUORUM)
                ? Set.of(PeekEffect.REDELIVERED, PeekEffect.DELIVERY_COUNTED)
                : Set.of(PeekEffect.REDELIVERED);
    }

    /** Peeks when all of the queue is ready: a closing channel gives messages back a moment after the peek returned. */
    private static PeekResult eventually(Supplier<PeekResult> peek, String queue, long ready) {
        awaitReady(queue, ready);
        return peek.get();
    }

    private static PeekResult peek(String queue, String type, int limit) {
        return peek(queue, type, limit, Set.of());
    }

    private static PeekResult peek(String queue, String type, int limit, Set<PeekEffect> accepted) {
        return messages.peek(id(type, queue), Scope.whole(), new PeekRequest(limit, 1024, accepted));
    }

    private static ResourceId id(String type, String name) {
        return ResourceId.of("rabbitmq." + type + "-queue", "/", name);
    }

    private String queue(String type, Map<String, Object> arguments) {
        String name = "peek-" + UUID.randomUUID().toString().substring(0, 8);
        admin.declareQueue("/", name, type, arguments);
        queues.add(name);
        return name;
    }

    private static List<String> ids(int count) {
        return IntStream.range(0, count).mapToObj(Integer::toString).toList();
    }

    private static String body(Message message) {
        return new String(message.body().bytes().orElseThrow().toByteArray());
    }

    private static void publish(String queue, int count) throws Exception {
        try (Channel channel = raw.createChannel()) {
            channel.confirmSelect();
            for (int i = 0; i < count; i++) {
                channel.basicPublish("", queue, null, Integer.toString(i).getBytes());
            }
            channel.waitForConfirmsOrDie(WAIT.toMillis());
        }
    }

    private static long ready(String queue) {
        try (Channel channel = raw.createChannel()) {
            return channel.queueDeclarePassive(queue).getMessageCount();
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    private static void awaitReady(String queue, long count) {
        assertThat(RabbitMq.eventually(WAIT, () -> ready(queue), n -> n == count))
                .isEqualTo(count);
    }

    /** Takes every message out of {@code queue}, until none comes for a while. */
    private static List<Delivery> receive(String queue) throws Exception {
        BlockingQueue<Delivery> arrived = new LinkedBlockingQueue<>();
        List<Delivery> out = new ArrayList<>();
        try (Channel channel = raw.createChannel()) {
            channel.basicConsume(queue, true, (tag, delivery) -> arrived.add(delivery), tag -> {});
            Delivery next = arrived.poll(QUIET.toMillis(), TimeUnit.MILLISECONDS);
            while (next != null) {
                out.add(next);
                next = arrived.poll(QUIET.toMillis(), TimeUnit.MILLISECONDS);
            }
        }
        return out;
    }

    private record Context(ConnectOptions options) implements DriverContext {
        @Override
        public <T extends AutoCloseable> T shared(String key, Class<T> type, Supplier<T> factory) {
            return factory.get();
        }

        @Override
        public void evict(String key) {
            // Nothing is kept.
        }
    }
}
