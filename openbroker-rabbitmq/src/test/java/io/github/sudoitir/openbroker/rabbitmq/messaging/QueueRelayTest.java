package io.github.sudoitir.openbroker.rabbitmq.messaging;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.after;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.ConfirmCallback;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.Consumer;
import com.rabbitmq.client.Envelope;
import com.rabbitmq.client.GetResponse;
import com.rabbitmq.client.Return;
import com.rabbitmq.client.ReturnCallback;
import com.rabbitmq.client.ShutdownListener;
import com.rabbitmq.client.ShutdownSignalException;
import com.rabbitmq.client.impl.AMQImpl;
import io.github.sudoitir.openbroker.BrokerException;
import io.github.sudoitir.openbroker.Deadline;
import io.github.sudoitir.openbroker.Status;
import io.github.sudoitir.openbroker.messaging.BulkEnd;
import io.github.sudoitir.openbroker.messaging.BulkOutcome;
import io.github.sudoitir.openbroker.messaging.Count;
import io.github.sudoitir.openbroker.model.ResourceId;
import io.github.sudoitir.openbroker.rabbitmq.amqp.AmqpConnections;
import java.io.IOException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** What a move does when the broker answers in ways that a test cluster does not produce on request. */
class QueueRelayTest {

    private static final int NO_ROUTE = 312;
    private static final AMQP.BasicProperties PLAIN = new AMQP.BasicProperties();

    private final AmqpConnections connections = mock(AmqpConnections.class);
    private final Channel channel = mock(Channel.class);
    private volatile Optional<QueueLeader> leader = Optional.of(new QueueLeader("a", 1, 9, 9));
    private volatile ConfirmCallback confirmed;
    private volatile ConfirmCallback refused;
    private volatile ReturnCallback returned;
    private volatile ShutdownListener lost;
    private volatile Consumer consumer;

    @BeforeEach
    void open() throws IOException {
        Connection connection = mock(Connection.class);
        when(connections.connection(anyString(), any())).thenReturn(connection);
        when(connection.createChannel()).thenReturn(channel);
        when(channel.isOpen()).thenReturn(true);
        when(channel.queueDeclarePassive(anyString())).thenReturn(new AMQImpl.Queue.DeclareOk("q", 0, 0));
        when(channel.addConfirmListener(any(ConfirmCallback.class), any(ConfirmCallback.class)))
                .thenAnswer(call -> {
                    confirmed = call.getArgument(0);
                    refused = call.getArgument(1);
                    return null;
                });
        when(channel.addReturnListener(any(ReturnCallback.class))).thenAnswer(call -> {
            returned = call.getArgument(0);
            return null;
        });
        doAnswer(call -> lost = call.getArgument(0)).when(channel).addShutdownListener(any());
        doAnswer(call -> {
                    consumer.handleCancelOk("tag");
                    return null;
                })
                .when(channel)
                .basicCancel("tag");
    }

    /** The consumer is given {@code count} messages, whose bodies are their numbers. */
    private void deliver(int count) throws IOException {
        when(channel.basicConsume(anyString(), eq(false), any(Consumer.class))).thenAnswer(call -> {
            consumer = call.getArgument(2);
            for (int i = 1; i <= count; i++) {
                consumer.handleDelivery("tag", new Envelope(i, false, "", "source"), PLAIN, body(i));
            }
            return "tag";
        });
    }

    private static byte[] body(int number) {
        return Integer.toString(number).getBytes();
    }

    private interface Published {
        void number(int number) throws IOException;
    }

    private void onPublish(Published then) throws IOException {
        AtomicInteger number = new AtomicInteger();
        doAnswer(call -> {
                    then.number(number.incrementAndGet());
                    return null;
                })
                .when(channel)
                .basicPublish(anyString(), anyString(), anyBoolean(), any(), any());
    }

    private BulkOutcome move(long maximum, Duration time) {
        return move(maximum, 20, OptionalLong.empty(), time);
    }

    private BulkOutcome move(long maximum, int window, OptionalLong returnLimit, Duration time) {
        return new QueueRelay(
                        connections,
                        plan(maximum, window, returnLimit),
                        () -> leader,
                        Deadline.after(time, Clock.systemUTC()),
                        Clock.systemUTC())
                .run();
    }

    private static RelayPlan plan(long maximum, int window, OptionalLong returnLimit) {
        return new RelayPlan(
                ResourceId.of("rabbitmq.quorum-queue", "/", "source"),
                ResourceId.of("rabbitmq.quorum-queue", "/", "target"),
                maximum,
                true,
                maximum,
                0,
                window,
                OptionalLong.empty(),
                OptionalLong.empty(),
                returnLimit,
                true,
                true,
                Optional.of("admin"),
                false,
                List.of());
    }

    /** "None" from a queue that nobody leads is no answer. */
    @Test
    void aSourceThatNobodyLeadsIsNotCountedAsEmpty() throws Exception {
        deliver(3);
        onPublish(n -> {
            if (n == 2) {
                refused.handle(n, false);
            }
        });
        leader = Optional.empty();

        assertThat(move(5, Duration.ofSeconds(20)).left()).isInstanceOf(Count.Unavailable.class);
    }

    /** A message whose confirm is missing is never acknowledged along with the later ones. */
    @Test
    void aGapInTheConfirmsHoldsTheAcknowledgementsBack() throws Exception {
        deliver(20);
        AMQP.Connection.Close close = new AMQP.Connection.Close.Builder()
                .replyCode(320)
                .replyText("CONNECTION_FORCED")
                .build();
        onPublish(n -> {
            if (n > 1) {
                confirmed.handle(n, false);
            }
            if (n == 20) {
                CompletableFuture.delayedExecutor(1, TimeUnit.SECONDS)
                        .execute(
                                () -> lost.shutdownCompleted(new ShutdownSignalException(true, false, close, channel)));
            }
        });

        BulkOutcome outcome = move(400, Duration.ofSeconds(20));

        assertThat(outcome.end()).isEqualTo(BulkEnd.LINK_LOST);
        assertThat(outcome.done()).isZero();
        assertThat(outcome.unknown()).isEqualTo(20);
        verify(channel, never()).basicAck(anyLong(), anyBoolean());
    }

    /** What was acknowledged before the stop is not proven either, although the stop itself acknowledges nothing. */
    @Test
    void aStoppedMoveOfAQuorumQueueMayRepeatWhatItAcknowledgedBefore() throws Exception {
        deliver(20);
        when(channel.queueDeclarePassive(anyString())).thenReturn(new AMQImpl.Queue.DeclareOk("q", 7, 0));
        onPublish(n -> confirmed.handle(n, false));

        BulkOutcome outcome = move(400, Duration.ofSeconds(4));

        assertThat(outcome.end()).isEqualTo(BulkEnd.DEADLINE);
        assertThat(outcome.done()).isEqualTo(20);
        assertThat(outcome.unknown()).isZero();
        assertThat(outcome.mayRepeat()).isTrue();
    }

    /** The sizes that count are those received: a few messages come first, and large ones make the window smaller. */
    @Test
    void theWindowFollowsTheSizeOfWhatArrives() throws Exception {
        int large = 8 * 1024 * 1024;
        List<Integer> windows = new ArrayList<>();
        AtomicInteger tag = new AtomicInteger();
        doAnswer(call -> windows.add(call.getArgument(0))).when(channel).basicQos(anyInt());
        when(channel.basicConsume(anyString(), eq(false), any(Consumer.class))).thenAnswer(call -> {
            consumer = call.getArgument(2);
            // Small messages first, then a run of large ones.
            for (int i = 0; i < windows.getLast(); i++) {
                int number = tag.incrementAndGet();
                consumer.handleDelivery(
                        "tag", new Envelope(number, false, "", "source"), PLAIN, new byte[number > 20 ? large : 1]);
            }
            return "tag";
        });
        onPublish(n -> confirmed.handle(n, false));

        BulkOutcome outcome = move(62, 40, OptionalLong.empty(), Duration.ofSeconds(20));

        assertThat(outcome.done()).isEqualTo(62);
        assertThat(windows).startsWith(20, 40, 2);
    }

    /** What the source drops when it is given back is not left in it. */
    @Test
    void whatReachedItsDeliveryLimitIsNotCountedAsLeft() throws Exception {
        AMQP.BasicProperties often = new AMQP.BasicProperties.Builder()
                .headers(Map.of("x-delivery-count", 3L))
                .build();
        when(channel.basicConsume(anyString(), eq(false), any(Consumer.class))).thenAnswer(call -> {
            consumer = call.getArgument(2);
            consumer.handleDelivery("tag", new Envelope(1, true, "", "source"), often, body(1));
            return "tag";
        });
        onPublish(n -> refused.handle(n, false));

        assertThat(move(1, 20, OptionalLong.of(3), Duration.ofSeconds(20)).left())
                .isInstanceOf(Count.Unavailable.class);
    }

    @ParameterizedTest
    @ValueSource(ints = {995, 985})
    void doneLeftAndUnknownAddUp(int ready) throws Exception {
        deliver(5);
        when(channel.queueDeclarePassive(anyString())).thenReturn(new AMQImpl.Queue.DeclareOk("q", ready, 0));
        onPublish(n -> {
            if (n == 1) {
                confirmed.handle(1, false);
            } else if (n == 5) {
                refused.handle(5, false);
            }
        });

        BulkOutcome outcome = move(1_000, Duration.ofSeconds(30));

        assertThat(outcome.done()).isEqualTo(1);
        assertThat(outcome.unknown()).isEqualTo(3);
        assertThat(outcome.left()).isEqualTo(Count.estimate(996));
    }

    @Test
    void aMessageThatArrivesWhileTheEndIsProvenIsGivenBack() throws Exception {
        deliver(3);
        onPublish(n -> confirmed.handle(n, false));
        when(channel.basicGet(anyString(), eq(false)))
                .thenReturn(new GetResponse(new Envelope(4, false, "", "source"), PLAIN, body(4), 0));

        BulkOutcome outcome = move(3, Duration.ofSeconds(20));

        assertThat(outcome.done()).isEqualTo(3);
        assertThat(outcome.mayRepeat()).isTrue();
        verify(channel).basicNack(4, false, true);
    }

    /** The account lost its permission halfway: what the target confirmed before may be in both queues. */
    @Test
    void aRefusalAfterAConfirmDoesNotSayThatNothingWasTaken() throws Exception {
        deliver(5);
        AMQP.Channel.Close close = new AMQP.Channel.Close.Builder()
                .replyCode(403)
                .replyText("ACCESS_REFUSED - write access to exchange 'amq.default' refused")
                .build();
        onPublish(n -> {
            if (n == 1) {
                confirmed.handle(1, false);
            } else if (n == 2) {
                lost.shutdownCompleted(new ShutdownSignalException(false, false, close, channel));
            }
        });

        BulkOutcome outcome = move(5, Duration.ofSeconds(20));

        assertThat(outcome.end()).isEqualTo(BulkEnd.LINK_LOST);
        assertThat(outcome.unknown()).isPositive();
        assertThat(outcome.mayRepeat()).isTrue();
    }

    @Test
    void whatTheTargetReturnsIsGivenBackAndNotCountedAsMoved() throws Exception {
        deliver(5);
        onPublish(n -> {
            if (n > 2) {
                returned.handle(new Return(NO_ROUTE, "NO_ROUTE", "", "target", PLAIN, body(n)));
            }
            confirmed.handle(n, false);
        });

        BulkOutcome outcome = move(5, Duration.ofSeconds(20));

        assertThat(outcome.end()).isEqualTo(BulkEnd.TARGET_GONE);
        assertThat(outcome.done()).isEqualTo(2);
        assertThat(outcome.unknown()).isZero();
        verify(channel).basicAck(2, true);
        verify(channel).basicNack(5, true, true);
    }

    @Test
    void aConfirmBetweenReturnsIsNotBelieved() throws Exception {
        deliver(5);
        // The target went away and came back: 2 and 4 were returned, 3 and 5 may have reached the new one.
        onPublish(n -> {
            if (n == 5) {
                returned.handle(new Return(NO_ROUTE, "NO_ROUTE", "", "target", PLAIN, body(2)));
                returned.handle(new Return(NO_ROUTE, "NO_ROUTE", "", "target", PLAIN, body(4)));
                confirmed.handle(5, true);
            }
        });

        BulkOutcome outcome = move(5, Duration.ofSeconds(20));

        assertThat(outcome.done()).isEqualTo(1);
        assertThat(outcome.unknown()).isEqualTo(2);
        assertThat(outcome.mayRepeat()).isTrue();
    }

    @Test
    void whatTheTargetConfirmsAfterARefusalLeavesTheSource() throws Exception {
        deliver(5);
        onPublish(n -> {
            if (n == 5) {
                refused.handle(2, false);
                confirmed.handle(5, false);
                confirmed.handle(1, false);
                refused.handle(3, false);
                confirmed.handle(4, false);
            }
        });

        BulkOutcome outcome = move(5, Duration.ofSeconds(20));

        assertThat(outcome.end()).isEqualTo(BulkEnd.TARGET_REFUSED);
        assertThat(outcome.done()).isEqualTo(3);
        assertThat(outcome.left()).isEqualTo(Count.estimate(2));
        verify(channel).basicAck(1, true);
        verify(channel).basicAck(4, false);
        verify(channel).basicAck(5, false);
        verify(channel).basicNack(3, true, true);
    }

    @Test
    void aBrokerThatStopsReadingDoesNotHoldTheCallerPastTheDeadline() throws Exception {
        deliver(5);
        CountDownLatch never = new CountDownLatch(1);
        onPublish(n -> {
            if (n == 2) {
                try {
                    never.await();
                } catch (InterruptedException e) {
                    throw new IOException(e);
                }
            }
        });
        long start = System.nanoTime();

        BulkOutcome outcome = move(5, Duration.ofSeconds(1));

        assertThat(Duration.ofNanos(System.nanoTime() - start)).isLessThan(Duration.ofSeconds(5));
        assertThat(outcome.end()).isEqualTo(BulkEnd.DEADLINE);
        assertThat(outcome.done()).isZero();
        assertThat(outcome.unknown()).isEqualTo(2);
        assertThat(outcome.mayRepeat()).isTrue();
        assertThat(outcome.left()).isInstanceOf(Count.Unavailable.class);
        // The confirms come too late: the caller was told that nothing was done.
        confirmed.handle(2, true);
        never.countDown();
        verify(channel, after(1_000).never()).basicAck(anyLong(), anyBoolean());
        verify(channel, times(2)).basicPublish(anyString(), anyString(), anyBoolean(), any(), any());
    }

    /**
     * A channel that publishes to a quorum queue while it is deleted can wait for the queue longer than a minute, and
     * answers nothing until then: neither a confirm nor a cancel.
     */
    /** The question needs a channel of its own, and the connection has none left. */
    @Test
    void aMoveThatCannotAskForItsTargetKeepsItsCounts() throws Exception {
        deliver(5);
        onPublish(n -> {
            if (n <= 2) {
                confirmed.handle(n, false);
            }
        });
        Connection connection = connections.connection("/", null);
        when(connection.createChannel()).thenReturn(channel, (Channel) null);

        BulkOutcome outcome = move(5, 2, OptionalLong.empty(), Duration.ofSeconds(4));

        assertThat(outcome.end()).isEqualTo(BulkEnd.DEADLINE);
        assertThat(outcome.done() + outcome.unknown()).isEqualTo(5);
        assertThat(outcome.unknown()).isGreaterThanOrEqualTo(3);
    }

    /** RabbitMQ answers 404 for a queue that is there and cannot be reached, too. */
    @Test
    void aTargetOnANodeThatIsDownIsNotCalledDeleted() throws Exception {
        deliver(5);
        onPublish(n -> {});
        Channel other = mock(Channel.class);
        when(other.queueDeclarePassive("target"))
                .thenThrow(new IOException(new ShutdownSignalException(
                        false,
                        false,
                        new AMQImpl.Channel.Close(
                                404,
                                "NOT_FOUND - home node 'rabbit@b' of durable queue 'target' in vhost '/' is down or inaccessible",
                                50,
                                10),
                        null)));
        Connection connection = connections.connection("/", null);
        when(connection.createChannel()).thenReturn(channel, other);

        BulkOutcome outcome = move(5, 2, OptionalLong.empty(), Duration.ofSeconds(20));

        assertThat(outcome.end()).isEqualTo(BulkEnd.TARGET_GONE);
        assertThat(outcome.notDoneReason()).contains("exists").doesNotContain("deleted");
    }

    @Test
    void aTargetThatIsGoneWhileTheChannelIsSilentEndsTheMove() throws Exception {
        deliver(5);
        onPublish(n -> {
            if (n <= 2) {
                confirmed.handle(n, false);
            }
        });
        CountDownLatch never = new CountDownLatch(1);
        doAnswer(call -> never.await(1, TimeUnit.MINUTES)).when(channel).basicCancel("tag");
        doAnswer(call -> never.await(1, TimeUnit.MINUTES)).when(channel).close();
        Channel other = mock(Channel.class);
        when(other.queueDeclarePassive("target")).thenThrow(new IOException(notFound()));
        Connection connection = connections.connection("/", null);
        when(connection.createChannel()).thenReturn(channel, other);
        long start = System.nanoTime();

        BulkOutcome outcome = move(5, 2, OptionalLong.empty(), Duration.ofSeconds(20));

        assertThat(Duration.ofNanos(System.nanoTime() - start)).isLessThan(Duration.ofSeconds(8));
        assertThat(outcome.end()).isEqualTo(BulkEnd.TARGET_GONE);
        assertThat(outcome.done() + outcome.unknown()).isEqualTo(5);
        assertThat(outcome.unknown()).isGreaterThanOrEqualTo(3);
        assertThat(outcome.mayRepeat()).isTrue();
        assertThat(outcome.notDoneReason()).isEqualTo("The target was deleted.");
        never.countDown();
    }

    private static ShutdownSignalException notFound() {
        return new ShutdownSignalException(
                false,
                false,
                new AMQImpl.Channel.Close(404, "NOT_FOUND - no queue 'target' in vhost '/'", 50, 10),
                null);
    }

    /** The clock can be set back during a move, and then the deadline alone does not stop the abandoned thread. */
    @Test
    void anAbandonedMovePublishesNothingMoreWhenTheClockWasSetBack() throws Exception {
        deliver(5);
        CountDownLatch never = new CountDownLatch(1);
        onPublish(n -> {
            if (n == 2) {
                try {
                    never.await();
                } catch (InterruptedException e) {
                    throw new IOException(e);
                }
            }
        });
        Clock stopped = Clock.fixed(Instant.now(), ZoneOffset.UTC);

        BulkOutcome outcome = new QueueRelay(
                        connections,
                        plan(5, 20, OptionalLong.empty()),
                        () -> leader,
                        Deadline.after(Duration.ofMillis(500), stopped),
                        stopped)
                .run();

        assertThat(outcome.end()).isEqualTo(BulkEnd.DEADLINE);
        never.countDown();
        verify(channel, after(1_000).times(2)).basicPublish(anyString(), anyString(), anyBoolean(), any(), any());
        verify(channel, never()).basicAck(anyLong(), anyBoolean());
    }

    @Test
    void aRefusedAccountFailsTheCallBecauseNothingWasTaken() throws Exception {
        deliver(3);
        AMQP.Channel.Close close = new AMQP.Channel.Close.Builder()
                .replyCode(403)
                .replyText("ACCESS_REFUSED - write access to exchange 'amq.default' refused")
                .build();
        onPublish(n -> {
            if (n == 1) {
                lost.shutdownCompleted(new ShutdownSignalException(false, false, close, channel));
            }
        });
        Duration time = Duration.ofSeconds(20);

        assertThatThrownBy(() -> move(3, time))
                .isInstanceOfSatisfying(
                        BrokerException.class, e -> assertThat(e.status()).isEqualTo(Status.PERMISSION_DENIED));
    }
}
