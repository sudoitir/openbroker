package io.github.sudoitir.openbroker.rabbitmq.messaging;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.ConfirmCallback;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.Consumer;
import com.rabbitmq.client.Envelope;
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
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** What a move does when the broker answers in ways that a test cluster does not produce on request. */
class QueueRelayTest {

    private static final int NO_ROUTE = 312;
    private static final AMQP.BasicProperties PLAIN = new AMQP.BasicProperties();

    private final AmqpConnections connections = mock(AmqpConnections.class);
    private final Channel channel = mock(Channel.class);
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
        RelayPlan plan = new RelayPlan(
                ResourceId.of("rabbitmq.quorum-queue", "/", "source"),
                ResourceId.of("rabbitmq.quorum-queue", "/", "target"),
                maximum,
                true,
                maximum,
                0,
                200,
                OptionalLong.empty(),
                false,
                OptionalLong.empty(),
                true,
                true,
                Optional.of("admin"),
                false,
                List.of());
        return new QueueRelay(connections, plan, Deadline.after(time, Clock.systemUTC()), Clock.systemUTC()).run();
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
        never.countDown();
        // The thread that was held publishes and acknowledges nothing more.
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
