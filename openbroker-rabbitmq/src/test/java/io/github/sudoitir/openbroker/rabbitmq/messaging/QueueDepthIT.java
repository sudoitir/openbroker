package io.github.sudoitir.openbroker.rabbitmq.messaging;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;

import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import io.github.sudoitir.openbroker.BrokerException;
import io.github.sudoitir.openbroker.ClusterConnection;
import io.github.sudoitir.openbroker.ConnectOptions;
import io.github.sudoitir.openbroker.CredentialSource;
import io.github.sudoitir.openbroker.ErrorReasons;
import io.github.sudoitir.openbroker.Partial;
import io.github.sudoitir.openbroker.Timeouts;
import io.github.sudoitir.openbroker.messaging.Count;
import io.github.sudoitir.openbroker.model.ResourceId;
import io.github.sudoitir.openbroker.model.Scope;
import io.github.sudoitir.openbroker.operation.Operation;
import io.github.sudoitir.openbroker.operation.OperationResult;
import io.github.sudoitir.openbroker.rabbitmq.RabbitMq;
import io.github.sudoitir.openbroker.rabbitmq.RabbitMqDriver;
import io.github.sudoitir.openbroker.rabbitmq.RabbitMqTestCluster;
import io.github.sudoitir.openbroker.spi.DriverContext;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * What the driver says a queue holds, and does because of it, when the broker's own answer is wrong: a quorum queue
 * whose leader is slow or gone counts as empty in a passive declare, and management's numbers are seconds old.
 */
class QueueDepthIT {

    private static final Duration WAIT = Duration.ofSeconds(30);
    private static final String CLASSIC = "classic";
    private static final String QUORUM = "quorum";
    private static final String STREAM = "stream";

    private static ClusterConnection connection;
    private static RabbitMq admin;
    private static Connection raw;

    private final List<String> queues = new ArrayList<>();

    @BeforeAll
    static void connect() throws Exception {
        RabbitMqTestCluster rabbit = RabbitMqTestCluster.shared();
        connection = new RabbitMqDriver()
                .connect(
                        rabbit.spec(),
                        CredentialSource.of(rabbit.credentials()),
                        new Context(ConnectOptions.defaults()
                                .withTimeouts(Timeouts.fixed(Duration.ofSeconds(3), Duration.ofSeconds(25)))));
        admin = RabbitMq.of(rabbit, 0);
        String[] address = rabbit.amqpAddress(0).split(":");
        ConnectionFactory factory = new ConnectionFactory();
        factory.setHost(address[0]);
        factory.setPort(Integer.parseInt(address[1]));
        factory.setUsername(RabbitMqTestCluster.ADMIN_USER);
        factory.setPassword(RabbitMqTestCluster.ADMIN_PASSWORD);
        raw = factory.newConnection("queue-depth-it");
    }

    @AfterAll
    static void close() throws Exception {
        connection.close();
        raw.close();
    }

    @AfterEach
    void deleteQueues() {
        queues.forEach(name -> admin.send("DELETE", "/api/queues/%2F/" + name, null));
    }

    // ---- count ---------------------------------------------------------------------------------

    @Test
    void aSlowLeaderIsNotCountedAsNoMessages() throws Exception {
        String queue = queue(QUORUM);
        publish(queue, 20);

        CompletableFuture<Void> back = silent(queue, Duration.ofSeconds(4));
        Count slow = count(QUORUM, queue);
        back.join();

        assertThat(slow).isNotIn(Count.exact(0), Count.estimate(0));
        assertThat(count(QUORUM, queue)).isEqualTo(Count.exact(20));
    }

    /** Without a leader the broker gives its false answer at once. */
    @Test
    void aMissingLeaderIsNotCountedAsNoMessages() throws Exception {
        String queue = queue(QUORUM);
        publish(queue, 20);
        assertThat(RabbitMq.eventually(WAIT, () -> admin.messagesReady("/", queue), n -> n == 20))
                .isEqualTo(20);

        leader(queue, "ra:stop_server(quorum_queues, P)");
        Count gone = count(QUORUM, queue);
        leader(queue, "ra:restart_server(quorum_queues, P)");

        assertThat(gone).isNotIn(Count.exact(0), Count.estimate(0));
        assertThat(RabbitMq.eventually(WAIT, () -> count(QUORUM, queue), Count.exact(20)::equals))
                .isEqualTo(Count.exact(20));
    }

    /** Nothing gives the false answer away: no sample has seen the messages. */
    @Test
    void aMissingLeaderIsNotTakenForEmptyBeforeTheFirstSample() throws Exception {
        String queue = queue(QUORUM);
        publish(queue, 20);

        leader(queue, "ra:stop_server(quorum_queues, P)");
        Count gone = count(QUORUM, queue);
        Partial<OperationResult> deleted = delete(QUORUM, queue);
        leader(queue, "ra:restart_server(quorum_queues, P)");

        assertThat(gone).isNotIn(Count.exact(0), Count.estimate(0));
        assertThat(failure(deleted).reason()).isIn(ErrorReasons.PRECONDITION_FAILED, ErrorReasons.NOT_EMPTY);
        assertThat(RabbitMq.eventually(WAIT, () -> count(QUORUM, queue), Count.exact(20)::equals))
                .isEqualTo(Count.exact(20));
    }

    @ParameterizedTest
    @ValueSource(strings = {CLASSIC, QUORUM})
    void anEmptyQueueIsStillCountedAsEmpty(String type) throws Exception {
        String queue = queue(type);
        assertThat(count(type, queue)).isEqualTo(Count.exact(0));

        publish(queue, 3);
        assertThat(count(type, queue)).isEqualTo(Count.exact(3));
        try (Channel channel = raw.createChannel()) {
            channel.queuePurge(queue);
        }

        assertThat(RabbitMq.eventually(WAIT, () -> count(type, queue), Count.exact(0)::equals))
                .isEqualTo(Count.exact(0));
    }

    /** Management says only seconds later that the messages are with the consumer. */
    @ParameterizedTest
    @ValueSource(strings = {CLASSIC, QUORUM})
    void whatAConsumerJustTookIsNotCountedAsNoMessages(String type) throws Exception {
        String queue = queue(type);
        try (Channel holder = raw.createChannel()) {
            holder.basicConsume(queue, false, (tag, d) -> {}, tag -> {});
            publish(queue, 3);
            assertThat(RabbitMq.eventually(WAIT, () -> readyNow(queue), n -> n == 0))
                    .isZero();

            assertThat(count(type, queue)).isNotEqualTo(Count.exact(0));
        }
    }

    // ---- a queue that is named as another kind ---------------------------------------------------

    /** RabbitMQ takes no notice of if-empty for a stream, so the wrong name must not get as far as the delete. */
    @ParameterizedTest
    @CsvSource({
        "stream, classic",
        "stream, quorum",
        "quorum, classic",
        "quorum, stream",
        "classic, quorum",
        "classic, stream"
    })
    void aQueueThatIsNamedAsAnotherKindIsNeitherCountedNorDeleted(String type, String named) throws Exception {
        String queue = queue(type);
        publish(queue, 20);

        assertThatExceptionOfType(BrokerException.class)
                .isThrownBy(() -> count(named, queue))
                .satisfies(e -> assertThat(e.reason()).isEqualTo(ErrorReasons.PRECONDITION_FAILED))
                .withMessageContaining(type);
        for (Operation delete : List.of(new Operation.Delete(true, false), new Operation.Delete(false, true))) {
            BrokerException refused = failure(run(named, queue, delete));
            assertThat(refused.reason()).isEqualTo(ErrorReasons.PRECONDITION_FAILED);
            assertThat(refused).hasMessageContaining(type);
        }
        assertThat(count(type, queue)).isIn(Count.exact(20), Count.estimate(20));
    }

    // ---- delete if empty -----------------------------------------------------------------------

    /** Management knows of the messages only seconds later. */
    @ParameterizedTest
    @ValueSource(strings = {CLASSIC, QUORUM, STREAM})
    void aQueueThatWasJustFilledIsNotDeletedAsEmpty(String type) throws Exception {
        String queue = queue(type);
        publish(queue, 3);

        assertThat(failure(delete(type, queue)).reason()).isEqualTo(ErrorReasons.NOT_EMPTY);
        assertThat(admin.exists("/api/queues/%2F/" + queue)).isTrue();
    }

    @Test
    void aQueueWithASlowLeaderIsNotDeletedAsEmpty() throws Exception {
        String queue = queue(QUORUM);
        publish(queue, 3);

        CompletableFuture<Void> back = silent(queue, Duration.ofSeconds(4));
        Partial<OperationResult> result = delete(QUORUM, queue);
        back.join();

        assertThat(failure(result).reason()).isIn(ErrorReasons.PRECONDITION_FAILED, ErrorReasons.NOT_EMPTY);
        assertThat(count(QUORUM, queue)).isEqualTo(Count.exact(3));
    }

    /** What a consumer holds is only in a sample, so the queue is not proven to be empty. */
    @ParameterizedTest
    @ValueSource(strings = {CLASSIC, QUORUM})
    void aQueueWhoseMessagesAConsumerHoldsIsNotDeletedAsEmpty(String type) throws Exception {
        String queue = queue(type);
        try (Channel holder = raw.createChannel()) {
            holder.basicConsume(queue, false, (tag, d) -> {}, tag -> {});
            publish(queue, 3);

            assertThat(failure(run(type, queue, new Operation.Delete(true, true)))
                            .reason())
                    .isIn(ErrorReasons.HAS_CONSUMERS, ErrorReasons.NOT_EMPTY);
        }
        assertThat(RabbitMq.eventually(WAIT, () -> count(type, queue), Count.exact(3)::equals))
                .isEqualTo(Count.exact(3));
    }

    /** RabbitMQ's own if-empty looks at the ready messages only. */
    @ParameterizedTest
    @ValueSource(strings = {CLASSIC, QUORUM})
    void aQueueWhoseMessagesWereTakenOneByOneIsNotDeletedAsEmpty(String type) throws Exception {
        String queue = queue(type);
        try (Channel holder = raw.createChannel()) {
            publish(queue, 3);
            for (int i = 0; i < 3; i++) {
                assertThat(holder.basicGet(queue, false)).isNotNull();
            }
            awaitHeld(queue, 3);

            assertThat(failure(delete(type, queue)).reason()).isEqualTo(ErrorReasons.NOT_EMPTY);
        }
        assertThat(RabbitMq.eventually(WAIT, () -> readyNow(queue), n -> n == 3))
                .isEqualTo(3);
    }

    @ParameterizedTest
    @ValueSource(strings = {CLASSIC, QUORUM})
    void aQueueWhoseMessagesACancelledConsumerHoldsIsNotDeletedAsEmpty(String type) throws Exception {
        String queue = queue(type);
        try (Channel holder = raw.createChannel()) {
            String tag = holder.basicConsume(queue, false, (t, d) -> {}, t -> {});
            publish(queue, 3);
            awaitHeld(queue, 3);
            holder.basicCancel(tag);

            assertThat(failure(delete(type, queue)).reason()).isEqualTo(ErrorReasons.NOT_EMPTY);
        }
        assertThat(RabbitMq.eventually(WAIT, () -> readyNow(queue), n -> n == 3))
                .isEqualTo(3);
    }

    /** A stream whose writer does not answer delivers nothing, like an empty one. */
    @Test
    void aSilentStreamIsNotDeletedAsEmpty() throws Exception {
        String queue = queue(STREAM);
        publish(queue, 3);

        CompletableFuture<Void> back = silent(queue, Duration.ofSeconds(20));
        Partial<OperationResult> result = delete(STREAM, queue);
        back.join();

        assertThat(failure(result).reason()).isIn(ErrorReasons.PRECONDITION_FAILED, ErrorReasons.NOT_EMPTY);
        assertThat(admin.exists("/api/queues/%2F/" + queue)).isTrue();
    }

    @ParameterizedTest
    @ValueSource(strings = {CLASSIC, QUORUM, STREAM})
    void anEmptyQueueIsDeleted(String type) {
        String queue = queue(type);

        assertThat(delete(type, queue).failures()).isEmpty();
        assertThat(admin.exists("/api/queues/%2F/" + queue)).isFalse();
    }

    // ---- purge ---------------------------------------------------------------------------------

    @ParameterizedTest
    @ValueSource(strings = {CLASSIC, QUORUM})
    void aPurgeSaysHowManyMessagesItRemovesNow(String type) throws Exception {
        String queue = queue(type);
        publish(queue, 5);

        assertThat(connection
                        .operations()
                        .preview(id(type, queue), Operation.purge(), Scope.whole())
                        .estimate()
                        .count())
                .isEqualTo(Count.estimate(5));
        assertThat(run(type, queue, Operation.purge()).value().affected()).hasValue(5);
        assertThat(ready(queue)).isZero();
    }

    @Test
    void aPurgeOfAQueueWithASlowLeaderDoesNotSayItRemovedNothing() throws Exception {
        String queue = queue(QUORUM);
        publish(queue, 5);

        CompletableFuture<Void> back = silent(queue, Duration.ofSeconds(4));
        Partial<OperationResult> result = run(QUORUM, queue, Operation.purge());
        back.join();

        result.value().affected().ifPresent(n -> assertThat(n).isEqualTo(5));
    }

    // ---- helpers -------------------------------------------------------------------------------

    private static Count count(String type, String queue) {
        return connection
                .messages()
                .count(id(type, queue), Scope.whole(), Optional.empty())
                .value()
                .count();
    }

    private static Partial<OperationResult> delete(String type, String queue) {
        return run(type, queue, new Operation.Delete(true, false));
    }

    private static Partial<OperationResult> run(String type, String queue, Operation operation) {
        return connection.operations().execute(id(type, queue), operation, Scope.whole());
    }

    private static BrokerException failure(Partial<OperationResult> result) {
        assertThat(result.failures()).hasSize(1);
        return result.failures().values().iterator().next();
    }

    /** Holds the leader of a quorum queue, so that it answers nothing until the result is there. */
    private static CompletableFuture<Void> silent(String queue, Duration time) {
        leader(queue, "sys:suspend(P)");
        return CompletableFuture.runAsync(
                () -> leader(queue, "sys:resume(P)"),
                CompletableFuture.delayedExecutor(time.toMillis(), TimeUnit.MILLISECONDS));
    }

    /** Runs Erlang in the broker, with the queue's leader as {@code P}. */
    private static void leader(String queue, String code) {
        RabbitMqTestCluster.shared()
                .rabbitmqctl(
                        0,
                        "eval",
                        "{ok, Q} = rabbit_amqqueue:lookup(rabbit_misc:r(<<\"/\">>, queue, <<\"" + queue
                                + "\">>)), P = amqqueue:get_pid(Q), " + code + ".");
    }

    private static ResourceId id(String type, String name) {
        return ResourceId.of("rabbitmq." + (type.equals(STREAM) ? type : type + "-queue"), "/", name);
    }

    private String queue(String type) {
        String name = "depth-" + UUID.randomUUID().toString().substring(0, 8);
        admin.declareQueue("/", name, type);
        queues.add(name);
        return name;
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

    /** Waits until management has seen that somebody holds {@code count} messages of the queue. */
    private static void awaitHeld(String queue, long count) {
        assertThat(RabbitMq.eventually(
                        WAIT,
                        () -> admin.get("/api/queues/%2F/" + queue)
                                .path("messages_unacknowledged")
                                .asLong(0),
                        n -> n == count))
                .isEqualTo(count);
    }

    private static long readyNow(String queue) {
        try {
            return ready(queue);
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    private static long ready(String queue) throws Exception {
        try (Channel channel = raw.createChannel()) {
            return channel.queueDeclarePassive(queue).getMessageCount();
        }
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
