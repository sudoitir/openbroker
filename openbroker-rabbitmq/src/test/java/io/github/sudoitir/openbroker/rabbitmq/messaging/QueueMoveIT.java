package io.github.sudoitir.openbroker.rabbitmq.messaging;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import com.rabbitmq.client.Delivery;
import com.rabbitmq.client.GetResponse;
import io.github.sudoitir.openbroker.BrokerException;
import io.github.sudoitir.openbroker.CallScope;
import io.github.sudoitir.openbroker.ConnectOptions;
import io.github.sudoitir.openbroker.CredentialSource;
import io.github.sudoitir.openbroker.Credentials;
import io.github.sudoitir.openbroker.Deadline;
import io.github.sudoitir.openbroker.ErrorReasons;
import io.github.sudoitir.openbroker.Status;
import io.github.sudoitir.openbroker.messaging.BulkEnd;
import io.github.sudoitir.openbroker.messaging.BulkNotice;
import io.github.sudoitir.openbroker.messaging.BulkOutcome;
import io.github.sudoitir.openbroker.messaging.BulkPreview;
import io.github.sudoitir.openbroker.messaging.Count;
import io.github.sudoitir.openbroker.messaging.MessageAction;
import io.github.sudoitir.openbroker.messaging.Selection;
import io.github.sudoitir.openbroker.model.ResourceId;
import io.github.sudoitir.openbroker.model.Scope;
import io.github.sudoitir.openbroker.rabbitmq.RabbitMq;
import io.github.sudoitir.openbroker.rabbitmq.RabbitMqTestCluster;
import io.github.sudoitir.openbroker.rabbitmq.admin.RabbitMqCluster;
import io.github.sudoitir.openbroker.rabbitmq.amqp.AmqpConnections;
import io.github.sudoitir.openbroker.rabbitmq.amqp.PooledAmqpConnections;
import io.github.sudoitir.openbroker.spi.DriverContext;
import java.io.IOException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Date;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;
import java.util.stream.IntStream;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * The move of a queue's messages against a real cluster, and what is left of it when something goes wrong. Every case
 * counts by receiving: a broker's counters are sampled, and a counter does not say which message is missing.
 */
class QueueMoveIT {

    private static final Duration WAIT = Duration.ofSeconds(60);
    private static final Duration QUIET = Duration.ofMillis(1500);
    private static final String QUORUM = "quorum";
    private static final String CLASSIC = "classic";

    private static RabbitMqCluster cluster;
    private static AmqpConnections connections;
    private static RabbitMqMessages messages;
    private static RabbitMq admin;
    private static Connection raw;

    private final List<String> queues = new ArrayList<>();

    @BeforeAll
    static void connect() throws Exception {
        RabbitMqTestCluster rabbit = RabbitMqTestCluster.shared();
        cluster = cluster(rabbit.credentials());
        connections = new PooledAmqpConnections(cluster);
        messages = new RabbitMqMessages(cluster, connections);
        admin = RabbitMq.of(rabbit, 0);
        String[] address = rabbit.amqpAddress(0).split(":");
        ConnectionFactory factory = new ConnectionFactory();
        factory.setHost(address[0]);
        factory.setPort(Integer.parseInt(address[1]));
        factory.setUsername(RabbitMqTestCluster.ADMIN_USER);
        factory.setPassword(RabbitMqTestCluster.ADMIN_PASSWORD);
        raw = factory.newConnection("queue-move-it");
    }

    @AfterAll
    static void close() throws Exception {
        messages.close();
        cluster.close();
        raw.close();
    }

    @AfterEach
    void deleteQueues() {
        // A case may have deleted one itself.
        queues.forEach(name -> admin.send("DELETE", "/api/queues/%2F/" + name, null));
    }

    // ---- what a move keeps ---------------------------------------------------------------------

    @ParameterizedTest
    @CsvSource({"classic,classic", "classic,quorum", "quorum,classic", "quorum,quorum"})
    void aMoveTakesEveryMessageUnchangedAndInOrder(String from, String to) throws Exception {
        String source = queue(from, Map.of());
        String target = queue(to, Map.of());
        AMQP.BasicProperties properties = new AMQP.BasicProperties.Builder()
                .contentType("text/plain")
                .contentEncoding("identity")
                .deliveryMode(2)
                .priority(3)
                .correlationId("c-1")
                .replyTo("answers")
                .messageId("m-1")
                .timestamp(new Date(1_700_000_000_000L))
                .type("order")
                .appId("shop")
                .headers(Map.of("n", 7, "text", "x", "list", List.of(1, "two"), "table", Map.of("k", 5L)))
                .build();
        publish(source, 450, properties);

        BulkOutcome outcome = move(source, target, from, to, 1_000);

        assertThat(outcome)
                .isEqualTo(new BulkOutcome(450, List.of(), "", BulkEnd.SOURCE_EMPTY, Count.exact(0), 0, false));
        assertThat(bodies(source)).isEmpty();
        List<Delivery> moved = receive(target);
        assertThat(moved).extracting(QueueMoveIT::body).containsExactlyElementsOf(ids(450));
        AMQP.BasicProperties kept = moved.getFirst().getProperties();
        assertThat(kept.getHeaders()).hasSize(4).containsKeys("n", "text", "list", "table");
        assertThat(kept.getHeaders().get("n")).isEqualTo(7);
        assertThat(kept.getHeaders())
                .hasToString(received(properties).getHeaders().toString());
        assertThat(kept.builder().headers(null).build())
                .isEqualTo(properties.builder().headers(null).build());
    }

    @ParameterizedTest
    @ValueSource(strings = {CLASSIC, QUORUM})
    void aMoveNeverTakesMoreThanItsMaximumWhileOthersPublish(String type) throws Exception {
        String source = queue(type, Map.of());
        String target = queue(type, Map.of());
        publish(source, 500, null);
        AtomicBoolean running = new AtomicBoolean(true);
        CompletableFuture<Integer> published = CompletableFuture.supplyAsync(() -> {
            int n = 500;
            try (Channel channel = raw.createChannel()) {
                while (running.get()) {
                    channel.basicPublish("", source, null, Integer.toString(n++).getBytes());
                }
            } catch (Exception e) {
                throw new IllegalStateException(e);
            }
            return n;
        });

        BulkOutcome outcome = move(source, target, type, type, 333);
        running.set(false);
        int sent = published.join();

        assertThat(outcome.done()).isEqualTo(333);
        assertThat(outcome.end()).isEqualTo(BulkEnd.COMPLETE);
        assertThat(outcome.left()).isEqualTo(Count.exact(0));
        // What stays behind is not proven on a quorum queue, and then the outcome has to say so.
        assertThat(outcome.mayRepeat()).isEqualTo(type.equals(QUORUM));
        assertThat(bodies(target)).containsExactlyElementsOf(ids(333));
        assertThat(bodies(source)).hasSize(sent - 333);
    }

    /** The outcome says that nothing is repeated only when nothing is: many small moves, each the whole queue. */
    @ParameterizedTest
    @ValueSource(strings = {CLASSIC, QUORUM})
    void aCleanOutcomeLeavesNothingBehind(String type) throws Exception {
        String source = queue(type, Map.of());
        String target = queue(type, Map.of());
        for (int round = 0; round < 25; round++) {
            publish(source, 1 + round * 9, null);

            BulkOutcome outcome = move(source, target, type, type, round % 2 == 0 ? 1 + round * 9 : 5_000);

            assertThat(outcome.mayRepeat()).isFalse();
            assertThat(outcome.done()).isEqualTo(1 + round * 9);
            assertThat(ready(source)).as("back in the source, round " + round).isZero();
        }
        assertThat(bodies(source)).isEmpty();
    }

    @Test
    void theHeadersThatWouldActAgainAreRemoved() throws Exception {
        String source = queue(CLASSIC, Map.of());
        String target = queue(CLASSIC, Map.of());
        String copies = queue(CLASSIC, Map.of());
        AMQP.BasicProperties properties = new AMQP.BasicProperties.Builder()
                .headers(Map.of("CC", List.of(copies), "keep", "yes"))
                .build();
        publish(source, 3, properties);
        assertThat(bodies(copies)).hasSize(3);

        assertThat(move(source, target, CLASSIC, CLASSIC, 10).done()).isEqualTo(3);

        assertThat(bodies(copies)).isEmpty();
        assertThat(receive(target))
                .hasSize(3)
                .allSatisfy(d -> assertThat(d.getProperties().getHeaders()).containsOnlyKeys("keep"));
    }

    /** On 3.13 a copied x-death header makes the broker drop the message when it expires on its way round again. */
    @ParameterizedTest
    @ValueSource(strings = {CLASSIC, QUORUM})
    void aDeadLetteredMessageSurvivesARetryThatExpiresAgain(String type) throws Exception {
        String dead = queue(type, Map.of());
        String retry = queue(
                type, Map.of("x-message-ttl", 300, "x-dead-letter-exchange", "", "x-dead-letter-routing-key", dead));
        publish(retry, 5, null);
        awaitReady(dead, 5);

        BulkOutcome outcome = move(dead, retry, type, type, 5);

        assertThat(outcome.done()).isEqualTo(5);
        awaitReady(dead, 5);
        assertThat(bodies(dead)).containsExactlyInAnyOrderElementsOf(ids(5));
    }

    // ---- what stops a move ---------------------------------------------------------------------

    @ParameterizedTest
    @ValueSource(strings = {CLASSIC, QUORUM})
    void aTargetDeletedHalfwayLosesNothing(String type) throws Exception {
        String source = queue(type, Map.of());
        String target = queue(type, Map.of());
        publish(source, 5_000, null);
        // What reached the target before it goes is taken by this consumer, so that it can be counted.
        List<String> taken = new ArrayList<>();
        Channel channel = raw.createChannel();
        CompletableFuture<Void> enough = new CompletableFuture<>();
        channel.basicConsume(
                target,
                true,
                (tag, d) -> {
                    synchronized (taken) {
                        taken.add(body(d));
                        if (taken.size() == 700) {
                            enough.complete(null);
                        }
                    }
                },
                tag -> {});
        CompletableFuture<Void> deleted = enough.thenRunAsync(() -> admin.deleteQueue("/", target));

        BulkOutcome outcome = move(source, target, type, type, 5_000);
        deleted.join();

        assertThat(outcome.end()).as(outcome.notDoneReason()).isEqualTo(BulkEnd.TARGET_GONE);
        assertThat(outcome.done()).isBetween(500L, 4_999L);
        List<String> left = bodies(source);
        // The broker deleted what the target still held, as it does for any message in a deleted queue; what the
        // outcome does not count as moved has to be in the source.
        assertThat((long) left.size()).isGreaterThanOrEqualTo(5_000 - outcome.done() - outcome.unknown());
        assertThat(new HashSet<>(left)).hasSameSizeAs(left);
        assertThat(left).containsAll(ids(5_000).subList((int) (outcome.done() + outcome.unknown()), 5_000));
    }

    @Test
    void aMissingTargetIsNotFoundAndNothingIsTaken() throws Exception {
        String source = queue(QUORUM, Map.of());
        publish(source, 3, null);

        assertThatThrownBy(() -> move(source, "no-such-" + UUID.randomUUID(), QUORUM, QUORUM, 10))
                .isInstanceOfSatisfying(
                        BrokerException.class, e -> assertThat(e.status()).isEqualTo(Status.NOT_FOUND));
        assertThat(bodies(source)).hasSize(3);
    }

    @ParameterizedTest
    @ValueSource(strings = {CLASSIC, QUORUM})
    void aFullTargetThatRefusesStopsTheMoveAndTheRestStays(String type) throws Exception {
        String source = queue(type, Map.of());
        String target = queue(type, Map.of("x-max-length", 50, "x-overflow", "reject-publish"));
        publish(source, 400, null);

        BulkPreview preview = preview(source, target, type, 400);
        BulkOutcome outcome = move(source, target, type, type, 400);

        assertThat(preview.refused()).isFalse();
        assertThat(preview.room()).contains(Count.estimate(50));
        assertThat(preview.notices()).extracting(BulkNotice::code).contains(BulkNotice.TARGET_LIMIT);
        assertThat(outcome.end()).isEqualTo(BulkEnd.TARGET_REFUSED);
        assertThat(outcome.unknown()).isZero();
        List<String> moved = bodies(target);
        List<String> left = bodies(source);
        assertThat((long) moved.size()).isEqualTo(outcome.done());
        assertAccounted(400, moved, left, outcome);
    }

    @ParameterizedTest
    @ValueSource(strings = {CLASSIC, QUORUM})
    void aTargetThatDropsItsOldestIsRefusedWithoutRoom(String type) throws Exception {
        String source = queue(type, Map.of());
        String target = queue(type, Map.of("x-max-length", 50));
        publish(source, 100, null);
        publish(target, 10, null);

        assertThat(preview(source, target, type, 100).refused()).isTrue();
        assertThatThrownBy(() -> move(source, target, type, type, 100))
                .isInstanceOfSatisfying(BrokerException.class, e -> {
                    assertThat(e.status()).isEqualTo(Status.FAILED_PRECONDITION);
                    assertThat(e.reason()).isEqualTo(ErrorReasons.DESTINATION_FULL);
                });
        assertThat(bodies(source)).hasSize(100);

        publish(source, 100, null);
        assertThat(preview(source, target, type, 40).notices())
                .extracting(BulkNotice::code)
                .contains(BulkNotice.TARGET_LIMIT);
        assertThat(move(source, target, type, type, 40).done()).isEqualTo(40);
        assertThat(bodies(target)).hasSize(50);
    }

    @ParameterizedTest
    @ValueSource(strings = {CLASSIC, QUORUM})
    void theRoomInBytesIsKeptToo(String type) throws Exception {
        String source = queue(type, Map.of());
        String target = queue(type, Map.of("x-max-length-bytes", 1_000));
        publishBytes(source, 20, 100);
        // The size of the source is sampled, and nothing can be compared before the first sample.
        awaitSampled(source, 20);
        RabbitMq.eventually(WAIT, () -> preview(source, target, type, 20).refused(), refused -> refused);

        assertThatThrownBy(() -> move(source, target, type, type, 20))
                .isInstanceOfSatisfying(
                        BrokerException.class, e -> assertThat(e.reason()).isEqualTo(ErrorReasons.DESTINATION_FULL));
        BulkOutcome outcome = move(source, target, type, type, 15);

        assertThat(outcome.end()).isEqualTo(BulkEnd.TARGET_REFUSED);
        // A quorum queue also counts the properties, so fewer than ten fit; what matters is that none is dropped.
        assertThat(outcome.done()).isBetween(1L, 10L);
        assertThat(outcome.left()).isEqualTo(Count.estimate(15 - outcome.done()));
        assertThat((long) receive(target).size()).isEqualTo(outcome.done());
        assertThat((long) receive(source).size()).isEqualTo(20 - outcome.done());
    }

    @ParameterizedTest
    @ValueSource(strings = {CLASSIC, QUORUM})
    void aCutConnectionLosesNothingAndSaysWhatIsUnknown(String type) throws Exception {
        String source = queue(type, Map.of());
        String target = queue(type, Map.of());
        publish(source, 20_000, null);
        CompletableFuture<Void> cutting = CompletableFuture.runAsync(() -> {
            RabbitMq.eventually(WAIT, () -> readyNow(target), n -> n > 500);
            pooled().abort(320, "cut by the test", 0);
        });

        BulkOutcome outcome = move(source, target, type, type, 20_000);
        cutting.join();

        assertThat(outcome.end()).isEqualTo(BulkEnd.LINK_LOST);
        assertThat(outcome.mayRepeat()).isTrue();
        assertThat(outcome.left()).isInstanceOf(Count.Unavailable.class);
        List<String> moved = bodies(target);
        List<String> left = bodies(source);
        assertAccounted(20_000, moved, left, outcome);
        assertThat((long) moved.size()).isBetween(outcome.done(), outcome.done() + outcome.unknown());
    }

    @Test
    void aDeliveryLimitIsNamedAndALimitOfNoneIsRefused() throws Exception {
        String limited = queue(QUORUM, Map.of("x-delivery-limit", 2));
        String none = queue(QUORUM, Map.of("x-delivery-limit", 0));
        String target = queue(QUORUM, Map.of("x-max-length", 5, "x-overflow", "reject-publish"));
        publish(limited, 600, null);
        publish(none, 3, null);
        // The management API reports a new queue's limit only after its first sample.
        assertThat(RabbitMq.eventually(
                        WAIT,
                        () -> preview(limited, target, QUORUM, 40).notices().stream()
                                .map(BulkNotice::code)
                                .toList(),
                        codes -> codes.contains(BulkNotice.DELIVERY_LIMIT)))
                .contains(BulkNotice.DELIVERY_LIMIT);

        assertThatThrownBy(() -> move(none, target, QUORUM, QUORUM, 3))
                .isInstanceOfSatisfying(
                        BrokerException.class, e -> assertThat(e.status()).isEqualTo(Status.FAILED_PRECONDITION));
        assertThat(bodies(none)).hasSize(3);

        // One interrupted move is one delivery: within the limit, so all of them are still there.
        BulkOutcome outcome = move(limited, target, QUORUM, QUORUM, 600);
        assertThat(outcome.end()).isEqualTo(BulkEnd.TARGET_REFUSED);
        assertAccounted(600, bodies(target), bodies(limited), outcome);
    }

    @ParameterizedTest
    @ValueSource(strings = {CLASSIC, QUORUM})
    void aMessageOfAnotherUserStopsTheMoveBeforeIt(String type) throws Exception {
        String user = "mover-" + UUID.randomUUID().toString().substring(0, 8);
        admin.createUser(user, "mover-secret", "administrator");
        admin.setPermissions("/", user, ".*", ".*", ".*");
        String source = queue(type, Map.of());
        String target = queue(type, Map.of());
        publish(source, 5, null);
        publish(
                source,
                1,
                new AMQP.BasicProperties.Builder()
                        .userId(RabbitMqTestCluster.ADMIN_USER)
                        .build());
        publish(source, 5, null);

        BulkOutcome outcome;
        try (RabbitMqCluster other = cluster(Credentials.usernamePassword(user, "mover-secret"));
                RabbitMqMessages mover = new RabbitMqMessages(other)) {
            outcome = move(mover, source, target, type, type, 11, WAIT);
        } finally {
            admin.send("DELETE", "/api/users/" + user, null);
        }

        assertThat(outcome.end()).isEqualTo(BulkEnd.MESSAGE_REFUSED);
        assertThat(outcome.done()).isEqualTo(5);
        assertThat(outcome.left()).isEqualTo(Count.estimate(6));
        assertThat(outcome.unknown()).isZero();
        assertThat(outcome.notDoneReason()).contains("user-id");
        assertThat(bodies(target)).hasSize(5);
        assertThat(bodies(source)).hasSize(6);
    }

    @ParameterizedTest
    @ValueSource(strings = {CLASSIC, QUORUM})
    void anActiveSingleConsumerIsRefusedAndOthersAreNamed(String type) throws Exception {
        String single = queue(type, Map.of("x-single-active-consumer", true));
        String shared = queue(type, Map.of());
        String target = queue(type, Map.of());
        try (Channel channel = raw.createChannel()) {
            channel.basicConsume(single, false, (tag, d) -> {}, tag -> {});
            channel.basicConsume(shared, false, (tag, d) -> {}, tag -> {});

            assertThatThrownBy(() -> move(single, target, type, type, 10))
                    .isInstanceOfSatisfying(
                            BrokerException.class, e -> assertThat(e.reason()).isEqualTo(ErrorReasons.HAS_CONSUMERS));
            assertThat(preview(shared, target, type, 10).notices())
                    .extracting(BulkNotice::code)
                    .contains(BulkNotice.OTHER_CONSUMERS);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {CLASSIC, QUORUM})
    void theDeadlineEndsAMoveAndSettlesIt(String type) throws Exception {
        String source = queue(type, Map.of());
        String target = queue(type, Map.of());
        publish(source, 60_000, null);

        BulkOutcome outcome;
        Ahead clock = new Ahead();
        try (RabbitMqCluster timed = cluster(
                        RabbitMqTestCluster.shared().credentials(),
                        ConnectOptions.defaults().withClock(clock));
                RabbitMqMessages own = new RabbitMqMessages(timed, new PooledAmqpConnections(timed))) {
            CompletableFuture<BulkOutcome> moving =
                    CompletableFuture.supplyAsync(() -> move(own, source, target, type, type, 60_000, WAIT));
            RabbitMq.eventually(WAIT, () -> readyNow(target), n -> n > 200);
            // Into the time that the move keeps for settling, however fast this machine is.
            clock.ahead = WAIT.minusSeconds(4);
            outcome = moving.join();
        }

        assertThat(outcome.end()).isEqualTo(BulkEnd.DEADLINE);
        assertThat(outcome.done()).isPositive();
        assertThat(outcome.unknown()).isZero();
        assertThat(outcome.left()).isEqualTo(Count.estimate(60_000 - outcome.done()));
        assertThat(outcome.mayRepeat()).as("not proven on a quorum queue").isEqualTo(type.equals(QUORUM));
        assertAccounted(60_000, bodies(target), bodies(source), outcome);
    }

    @Test
    void anInterruptedCallerGetsASettledOutcome() throws Exception {
        String source = queue(QUORUM, Map.of());
        String target = queue(QUORUM, Map.of());
        publish(source, 20_000, null);
        AtomicReference<BulkOutcome> outcome = new AtomicReference<>();
        AtomicBoolean flag = new AtomicBoolean();
        Thread caller = new Thread(() -> {
            outcome.set(move(source, target, QUORUM, QUORUM, 20_000));
            flag.set(Thread.currentThread().isInterrupted());
        });
        caller.start();
        RabbitMq.eventually(WAIT, () -> readyNow(target), n -> n > 200);
        caller.interrupt();
        caller.join();

        assertThat(outcome.get().end()).isEqualTo(BulkEnd.CANCELLED);
        assertThat(flag).isTrue();
        assertAccounted(20_000, bodies(target), bodies(source), outcome.get());
    }

    // ---- what a queue's settings would do to the messages --------------------------------------

    /** The move is the last consumer, and its end deletes such a queue with what is left in it. */
    @Test
    void aSourceThatGoesWithItsLastConsumerIsRefused() throws Exception {
        String source = temporary();
        String target = queue(CLASSIC, Map.of());
        publish(source, 100, null);

        assertRefused(source, target, CLASSIC, 10, ErrorReasons.PRECONDITION_FAILED);

        assertThat(bodies(target)).isEmpty();
        assertThat(ready(source)).isEqualTo(100);
        assertThat(preview(target, source, CLASSIC, 10).notices())
                .extracting(BulkNotice::code)
                .contains(BulkNotice.TARGET_TEMPORARY);
    }

    /** A policy counts from the moment it is set, not from the next sample of the management figures. */
    @ParameterizedTest
    @CsvSource({"classic,policies", "classic,operator-policies", "quorum,policies", "quorum,operator-policies"})
    void aPolicySetJustNowCounts(String type, String kind) throws Exception {
        String source = queue(type, Map.of());
        String target = queue(type, Map.of());
        publish(source, 145, null);
        // The queues are sampled without the policy, so an old sample says that there is no limit.
        awaitSampled(source, 145);

        try (Policy _ = policy(kind, target, Map.of("max-length", 50))) {
            assertRefused(source, target, type, 145, ErrorReasons.DESTINATION_FULL);
        }

        assertThat(bodies(source)).hasSize(145);
        assertThat(bodies(target)).isEmpty();
    }

    /** A quorum queue does not know this mode and drops its oldest message; a classic one sends on what it refuses. */
    @ParameterizedTest
    @ValueSource(strings = {CLASSIC, QUORUM})
    void aTargetThatDeadLettersWhatItRefusesIsRefused(String type) throws Exception {
        String source = queue(type, Map.of());
        String target = queue(type, Map.of());
        publish(source, 145, null);

        try (Policy _ = policy(
                "policies",
                target,
                Map.of(
                        "max-length",
                        50,
                        "overflow",
                        "reject-publish-dlx",
                        "dead-letter-exchange",
                        "",
                        "dead-letter-routing-key",
                        source))) {
            assertRefused(
                    source,
                    target,
                    type,
                    145,
                    type.equals(CLASSIC) ? ErrorReasons.NOT_SUPPORTED : ErrorReasons.DESTINATION_FULL);
        }

        assertThat(bodies(target)).isEmpty();
        assertThat(bodies(source)).hasSize(145);
    }

    /** Each attempt that the target refuses gives messages back, which uses up the source's delivery limit. */
    @ParameterizedTest
    @ValueSource(strings = {CLASSIC, QUORUM})
    void tryingAFullTargetAgainAndAgainLosesNothing(String to) throws Exception {
        String source = queue(QUORUM, Map.of("x-delivery-limit", 2));
        String target = queue(to, Map.of("x-max-length", 10, "x-overflow", "reject-publish"));
        publish(source, 100, null);

        BulkOutcome first = move(source, target, QUORUM, to, 100);
        assertThat(first.end()).isEqualTo(BulkEnd.TARGET_REFUSED);
        assertThat(first.done()).isEqualTo(10);
        assertThat(first.left()).isEqualTo(Count.estimate(90));
        for (int attempt = 0; attempt < 4; attempt++) {
            assertThatThrownBy(() -> move(source, target, QUORUM, to, 100))
                    .isInstanceOfSatisfying(
                            BrokerException.class,
                            e -> assertThat(e.reason()).isEqualTo(ErrorReasons.DESTINATION_FULL));
        }

        assertThat(receive(source)).hasSize(90).noneMatch(d -> d.getEnvelope().isRedeliver());
    }

    @ParameterizedTest
    @ValueSource(strings = {CLASSIC, QUORUM})
    void aTargetThatRemovesMessagesAtOnceIsRefused(String type) throws Exception {
        String source = queue(type, Map.of());
        String target = queue(type, Map.of("x-message-ttl", 0));
        publish(source, 5, null);

        assertRefused(source, target, type, 5, ErrorReasons.PRECONDITION_FAILED);

        assertThat(bodies(source)).hasSize(5);
    }

    @ParameterizedTest
    @ValueSource(strings = {CLASSIC, QUORUM})
    void aTargetThatExpiresUnusedIsNamedOrRefused(String type) throws Exception {
        String source = queue(type, Map.of());
        String soon = queue(type, Map.of("x-expires", 8_000));
        String later = queue(type, Map.of("x-expires", 3_600_000));
        publish(source, 5, null);

        assertRefused(source, soon, type, 5, ErrorReasons.PRECONDITION_FAILED);
        assertThat(preview(source, later, type, 5).notices())
                .extracting(BulkNotice::code)
                .contains(BulkNotice.TARGET_TEMPORARY);
        assertThat(move(source, later, type, type, 5).done()).isEqualTo(5);
    }

    /** What a consumer of the target holds counts again when it is given back. */
    @ParameterizedTest
    @CsvSource({
        "classic,x-max-length,10",
        "classic,x-max-length-bytes,1000",
        "quorum,x-max-length,10",
        "quorum,x-max-length-bytes,1500"
    })
    void whatAConsumerOfTheTargetHoldsTakesRoom(String type, String limit, int value) throws Exception {
        String source = queue(type, Map.of());
        String target = queue(type, Map.of(limit, value));
        publishBytes(source, 5, 101);
        publishBytes(target, 9, 100);
        long moved = 0;
        try (Channel holder = raw.createChannel()) {
            AtomicInteger held = new AtomicInteger();
            holder.basicConsume(target, false, (tag, d) -> held.incrementAndGet(), tag -> {});
            assertThat(RabbitMq.eventually(WAIT, held::get, n -> n == 9)).isEqualTo(9);

            moved = move(source, target, type, type, 5).done();
        } catch (BrokerException e) {
            assertThat(e.reason()).isEqualTo(ErrorReasons.DESTINATION_FULL);
        }

        assertThat(moved).isLessThan(5);
        assertThat(receive(target)).filteredOn(d -> d.getBody().length == 100).hasSize(9);
        assertThat((long) receive(source).size()).isEqualTo(5 - moved);
    }

    /** What the consumers of a quorum queue hold takes 11 seconds to know, and the refusal says how much time to give. */
    @Test
    void aCallTooShortToKnowTheRoomSaysHowLongIsEnough() throws Exception {
        String source = queue(QUORUM, Map.of());
        String target = queue(QUORUM, Map.of("x-max-length", 100));
        publish(source, 5, null);
        try (Channel holder = raw.createChannel()) {
            publish(target, 3, null);
            holder.basicConsume(target, false, (tag, d) -> {}, tag -> {});

            assertThatThrownBy(() -> move(messages, source, target, QUORUM, QUORUM, 5, Duration.ofSeconds(8)))
                    .isInstanceOfSatisfying(BrokerException.class, e -> {
                        assertThat(e.reason()).isEqualTo(ErrorReasons.DESTINATION_FULL);
                        assertThat(e.getMessage()).contains("20 seconds");
                    });
            assertThat(move(messages, source, target, QUORUM, QUORUM, 5, Duration.ofSeconds(20))
                            .done())
                    .isEqualTo(5);
        }
    }

    /** A quorum queue whose leader is slow says "no messages, no consumers", and a full target would look empty. */
    @Test
    void aTargetThatDoesNotAnswerIsNotTakenForEmpty() throws Exception {
        String source = queue(QUORUM, Map.of());
        String target = queue(QUORUM, Map.of("x-max-length", 100));
        publish(source, 50, null);
        publish(target, 100, null);

        CompletableFuture<Void> back = silent(target, Duration.ofSeconds(2));
        assertThatThrownBy(() -> move(source, target, QUORUM, QUORUM, 50))
                .isInstanceOfSatisfying(
                        BrokerException.class, e -> assertThat(e.reason()).isEqualTo(ErrorReasons.DESTINATION_FULL));
        back.join();

        assertThat(receive(target)).hasSize(100);
        assertThat(receive(source)).hasSize(50);
    }

    @Test
    void aSourceThatDoesNotAnswerIsNotCalledEmpty() throws Exception {
        String source = queue(QUORUM, Map.of());
        String target = queue(QUORUM, Map.of());
        publish(source, 50, null);

        CompletableFuture<Void> back = silent(source, Duration.ofSeconds(2));
        BulkOutcome outcome = move(source, target, QUORUM, QUORUM, 50);
        back.join();

        assertThat(outcome.done()).isEqualTo(50);
        assertThat(receive(target)).hasSize(50);
    }

    /** A quorum queue without a leader says "no messages" at once, and nothing has sampled the target's messages yet. */
    @ParameterizedTest
    @ValueSource(ints = {100, 200, 500, 1_500, 4_000})
    void aTargetWithoutALeaderIsNotTakenForEmpty(int stopped) throws Exception {
        String source = queue(QUORUM, Map.of());
        String target = queue(QUORUM, Map.of("x-max-length", 50));
        publish(source, 40, null);
        publish(target, 45, null);

        stopped(target, stopped);
        BulkPreview preview = null;
        try {
            preview = preview(source, target, QUORUM, 40);
        } catch (BrokerException e) {
            assertThat(e.status()).isIn(Status.FAILED_PRECONDITION, Status.DEADLINE_EXCEEDED);
        }
        awaitReady(target, 45);
        stopped(target, stopped);
        try {
            move(source, target, QUORUM, QUORUM, 40);
        } catch (BrokerException e) {
            assertThat(e.status()).isEqualTo(Status.FAILED_PRECONDITION);
        }
        awaitReady(target, 45);

        assertThat(receive(target)).hasSize(45);
        assertThat(receive(source)).hasSize(40);
        if (preview != null) {
            assertThat(preview.refused()).isTrue();
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {100, 200, 500, 1_500, 4_000})
    void aSourceWithoutALeaderIsNotCalledEmpty(int stopped) throws Exception {
        String source = queue(QUORUM, Map.of());
        String target = queue(QUORUM, Map.of());
        publish(source, 50, null);

        stopped(source, stopped);
        BulkOutcome outcome = move(source, target, QUORUM, QUORUM, 50);

        assertThat(outcome.end()).isNotEqualTo(BulkEnd.SOURCE_EMPTY);
        List<String> moved = bodies(target);
        assertAccounted(50, moved, bodies(source), outcome);
        assertThat(outcome.done()).isEqualTo(50);
    }

    /** The end of a move rests on this: only a leader answers that there is nothing to take. */
    @Test
    void aQueueWithoutALeaderDoesNotSayThatThereIsNothingToTake() throws Exception {
        String queue = queue(QUORUM, Map.of());
        publish(queue, 1, null);
        stopped(queue, 3_000);
        GetResponse taken = null;
        try (Channel channel = raw.createChannel()) {
            taken = channel.basicGet(queue, true);
            assertThat(taken).isNotNull();
        } catch (IOException _) {
            assertThat(taken).isNull();
        }
        awaitReady(queue, taken == null ? 1 : 0);
    }

    /** The first sample after the messages arrived counts, not the one before. */
    @ParameterizedTest
    @ValueSource(strings = {CLASSIC, QUORUM})
    void theRoomInBytesIsReadAfterTheLastMessage(String type) throws Exception {
        String source = queue(type, Map.of());
        String target = queue(type, Map.of("x-max-length-bytes", 10_000));
        publishBytes(target, 1, 100);
        awaitSampled(target, 1);
        publishBytes(source, 5, 1_000);
        publishBytes(target, 7, 1_000);

        assertThatThrownBy(() -> move(source, target, type, type, 5))
                .isInstanceOfSatisfying(
                        BrokerException.class, e -> assertThat(e.reason()).isEqualTo(ErrorReasons.DESTINATION_FULL));

        assertThat(receive(target)).hasSize(8);
        assertThat(receive(source)).hasSize(5);
    }

    @Test
    void aQueueOfAnotherTypeThanItsNameSaysIsRefused() throws Exception {
        String source = queue(QUORUM, Map.of());
        String target = queue(CLASSIC, Map.of());
        publish(source, 3, null);

        assertThatThrownBy(() -> move(source, target, CLASSIC, CLASSIC, 3)).isInstanceOf(BrokerException.class);
        assertThatThrownBy(() -> move(source, target, QUORUM, QUORUM, 3)).isInstanceOf(BrokerException.class);
        assertThat(bodies(source)).hasSize(3);
    }

    /** RabbitMQ takes any argument and says nothing of one it does not know, which a plugin may act on. */
    @ParameterizedTest
    @ValueSource(strings = {CLASSIC, QUORUM})
    void aSettingThatTheDriverDoesNotKnowIsRefused(String type) throws Exception {
        String source = queue(type, Map.of("owner", "team"));
        String unknown = queue(type, Map.of("x-message-deduplication", true));
        String target = queue(type, Map.of("owner", "team"));
        publish(source, 3, null);

        assertRefused(source, unknown, type, 3, ErrorReasons.NOT_SUPPORTED);
        assertThat(move(source, target, type, type, 3).done()).isEqualTo(3);
    }

    @Test
    void aTargetThatKeepsMessagesLessSafelyIsNamed() throws Exception {
        BulkPreview preview = messages.preview(
                id(QUORUM, queue(QUORUM, Map.of())),
                Scope.whole(),
                Selection.first(5),
                new MessageAction.Move(id(CLASSIC, queue(CLASSIC, Map.of()))));

        assertThat(preview.notices()).extracting(BulkNotice::code).contains(BulkNotice.SAFETY_REDUCED);
    }

    // ---- helpers -------------------------------------------------------------------------------

    private static void assertRefused(String source, String target, String type, long maximum, String reason) {
        assertThat(preview(source, target, type, maximum).notices())
                .filteredOn(BulkNotice::refuses)
                .extracting(BulkNotice::code)
                .contains(reason);
        assertThatThrownBy(() -> move(source, target, type, type, maximum))
                .isInstanceOfSatisfying(BrokerException.class, e -> {
                    assertThat(e.status()).isEqualTo(Status.FAILED_PRECONDITION);
                    assertThat(e.reason()).isEqualTo(reason);
                });
    }

    private interface Policy extends AutoCloseable {
        @Override
        void close();
    }

    /** Sets a policy or an operator policy on {@code queue} alone, until it is closed. */
    private static Policy policy(String kind, String queue, Map<String, Object> definition) {
        String path = "/api/" + kind + "/%2F/" + queue;
        assertThat(admin.send(
                                "PUT",
                                path,
                                Map.of("pattern", "^" + queue + "$", "definition", definition, "apply-to", "queues"))
                        .statusCode())
                .isEqualTo(201);
        return () -> admin.send("DELETE", path, null);
    }

    /** Holds the leader of a quorum queue, so that it answers nothing until the result is there. */
    private static CompletableFuture<Void> silent(String queue, Duration time) {
        String leader =
                "{ok, Q} = rabbit_amqqueue:lookup(rabbit_misc:r(<<\"/\">>, queue, <<\"" + queue + "\">>)), sys:";
        RabbitMqTestCluster.shared().rabbitmqctl(0, "eval", leader + "suspend(amqqueue:get_pid(Q)).");
        return CompletableFuture.runAsync(
                () -> RabbitMqTestCluster.shared().rabbitmqctl(0, "eval", leader + "resume(amqqueue:get_pid(Q))."),
                CompletableFuture.delayedExecutor(time.toMillis(), TimeUnit.MILLISECONDS));
    }

    /** Stops the quorum queue for {@code millis}, and returns once it says that it has no messages. */
    private static void stopped(String queue, int millis) {
        RabbitMqTestCluster.shared()
                .rabbitmqctl(
                        0,
                        "eval",
                        "{ok, Q} = rabbit_amqqueue:lookup(rabbit_misc:r(<<\"/\">>, queue, <<\"" + queue
                                + "\">>)), P = amqqueue:get_pid(Q), spawn(fun() -> timer:sleep(2000),"
                                + " ra:stop_server(quorum_queues, P), timer:sleep(" + millis
                                + "), ra:restart_server(quorum_queues, P) end).");
        Deadline longest = Deadline.after(WAIT, Clock.systemUTC());
        while (readyNow(queue) > 0) {
            assertThat(longest.expired(Clock.systemUTC())).isFalse();
        }
    }

    /** A queue that is deleted when its last consumer leaves. */
    private String temporary() {
        String name = "move-" + UUID.randomUUID().toString().substring(0, 8);
        admin.send("PUT", "/api/queues/%2F/" + name, Map.of("durable", true, "auto_delete", true));
        queues.add(name);
        return name;
    }

    /** Waits until management has sampled {@code queue} with {@code count} messages. */
    private static void awaitSampled(String queue, long count) {
        assertThat(RabbitMq.eventually(WAIT, () -> admin.messagesReady("/", queue), n -> n == count))
                .isEqualTo(count);
    }

    /** Nothing is lost, and what is in both is no more than the outcome admits. */
    private static void assertAccounted(int sent, List<String> moved, List<String> left, BulkOutcome outcome) {
        Set<String> all = new HashSet<>(moved);
        all.addAll(left);
        assertThat(all).as("in the target or in the source").hasSize(sent);
        int repeated = moved.size() + left.size() - sent;
        if (!outcome.mayRepeat()) {
            assertThat(repeated).as("in both").isZero();
        }
    }

    private static RabbitMqCluster cluster(Credentials credentials) {
        return cluster(credentials, ConnectOptions.defaults());
    }

    private static RabbitMqCluster cluster(Credentials credentials, ConnectOptions options) {
        return new RabbitMqCluster(
                RabbitMqTestCluster.shared().spec(), CredentialSource.of(credentials), new Context(options));
    }

    /** The system's time, or as far ahead of it as a case says. */
    private static final class Ahead extends Clock {
        private volatile Duration ahead = Duration.ZERO;

        @Override
        public Instant instant() {
            return Instant.now().plus(ahead);
        }

        @Override
        public ZoneId getZone() {
            return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(ZoneId zone) {
            return this;
        }
    }

    private static Connection pooled() {
        return connections.connection("/", Deadline.after(WAIT, Clock.systemUTC()));
    }

    private static ResourceId id(String type, String name) {
        return ResourceId.of("rabbitmq." + type + "-queue", "/", name);
    }

    private static BulkOutcome move(String source, String target, String from, String to, long maximum) {
        return move(messages, source, target, from, to, maximum, WAIT);
    }

    private static BulkOutcome move(
            RabbitMqMessages messages,
            String source,
            String target,
            String from,
            String to,
            long maximum,
            Duration time) {
        return ScopedValue.where(CallScope.DEADLINE, Deadline.after(time, Clock.systemUTC()))
                .call(() -> messages.bulk(
                                id(from, source),
                                Scope.whole(),
                                Selection.first(maximum),
                                new MessageAction.Move(id(to, target)))
                        .orThrow());
    }

    private static BulkPreview preview(String source, String target, String type, long maximum) {
        return messages.preview(
                id(type, source), Scope.whole(), Selection.first(maximum), new MessageAction.Move(id(type, target)));
    }

    private String queue(String type, Map<String, Object> arguments) {
        String name = "move-" + UUID.randomUUID().toString().substring(0, 8);
        admin.declareQueue("/", name, type, arguments);
        queues.add(name);
        return name;
    }

    private static List<String> ids(int count) {
        return IntStream.range(0, count).mapToObj(Integer::toString).toList();
    }

    private static void publish(String queue, int count, AMQP.BasicProperties properties) throws Exception {
        try (Channel channel = raw.createChannel()) {
            channel.confirmSelect();
            for (int i = 0; i < count; i++) {
                channel.basicPublish("", queue, properties, Integer.toString(i).getBytes());
            }
            channel.waitForConfirmsOrDie(WAIT.toMillis());
        }
    }

    private static void publishBytes(String queue, int count, int size) throws Exception {
        try (Channel channel = raw.createChannel()) {
            channel.confirmSelect();
            for (int i = 0; i < count; i++) {
                channel.basicPublish("", queue, null, new byte[size]);
            }
            channel.waitForConfirmsOrDie(WAIT.toMillis());
        }
    }

    private static long ready(String queue) throws Exception {
        try (Channel channel = raw.createChannel()) {
            return channel.queueDeclarePassive(queue).getMessageCount();
        }
    }

    private static long readyNow(String queue) {
        try {
            return ready(queue);
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    private static void awaitReady(String queue, long count) {
        assertThat(RabbitMq.eventually(WAIT, () -> readyNow(queue), n -> n == count))
                .isEqualTo(count);
    }

    /** The properties as a client reads them back: text in headers is a {@code LongString}. */
    private static AMQP.BasicProperties received(AMQP.BasicProperties properties) throws Exception {
        String name = "move-" + UUID.randomUUID().toString().substring(0, 8);
        admin.declareQueue("/", name, CLASSIC);
        try {
            publish(name, 1, properties);
            return receive(name).getFirst().getProperties();
        } finally {
            admin.deleteQueue("/", name);
        }
    }

    private static List<String> bodies(String queue) throws Exception {
        return receive(queue).stream().map(QueueMoveIT::body).toList();
    }

    private static String body(Delivery delivery) {
        return new String(delivery.getBody());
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
