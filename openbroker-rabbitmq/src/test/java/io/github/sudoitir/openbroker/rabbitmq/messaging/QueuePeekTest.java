package io.github.sudoitir.openbroker.rabbitmq.messaging;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.Envelope;
import com.rabbitmq.client.GetResponse;
import io.github.sudoitir.openbroker.BrokerException;
import io.github.sudoitir.openbroker.Deadline;
import io.github.sudoitir.openbroker.ErrorReasons;
import io.github.sudoitir.openbroker.Status;
import io.github.sudoitir.openbroker.messaging.Count;
import io.github.sudoitir.openbroker.messaging.PeekEffect;
import io.github.sudoitir.openbroker.messaging.PeekRequest;
import io.github.sudoitir.openbroker.messaging.PeekResult;
import io.github.sudoitir.openbroker.model.ResourceId;
import java.io.IOException;
import java.time.Clock;
import java.time.Duration;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

/** What a peek asks consent for, by release and by limit, and what it does when the broker fails or is silent. */
class QueuePeekTest {

    private String kind = "rabbitmq.quorum-queue";

    private static final int MIB = 1024 * 1024;

    private MessagingMocks mocks;

    @BeforeEach
    void open() throws IOException {
        mocks = new MessagingMocks(MessagingMocks.WITH_DATA);
        when(mocks.connection.isOpen()).thenReturn(true);
    }

    /** The release is 3.13, 4.2 or 4.4, as the driver sees it. */
    private void release(String version) {
        when(mocks.cluster.atLeast(anyInt(), anyInt())).thenReturn(!version.equals("3.13"));
        when(mocks.cluster.nackIsNotADelivery()).thenReturn(version.equals("4.4"));
    }

    private void messages(int count, int size) throws IOException {
        AtomicInteger given = new AtomicInteger();
        when(mocks.channel.basicGet(anyString(), anyBoolean())).thenAnswer(call -> {
            int number = given.incrementAndGet();
            return number > count
                    ? null
                    : new GetResponse(
                            new Envelope(number, false, "", "q"),
                            new AMQP.BasicProperties(),
                            new byte[size],
                            count - number);
        });
    }

    private PeekResult peek(int limit, Duration time, PeekEffect... accepted) {
        return new QueuePeek(
                        mocks.cluster,
                        mocks.connections,
                        ResourceId.of(kind, "/", "q"),
                        new PeekRequest(limit, 16, Set.of(accepted)),
                        Deadline.after(time, Clock.systemUTC()))
                .run();
    }

    private PeekResult peek(PeekEffect... accepted) {
        return peek(5, Duration.ofSeconds(10), accepted);
    }

    @ParameterizedTest
    @ValueSource(strings = {"{\"type\":\"stream\"}", "{\"type\":\"classic\"}", "{}"})
    void aQueueOfAnotherTypeOrOfNoneIsNotTouched(String info) throws IOException {
        release("4.4");
        messages(1, 1);
        mocks.info(info);

        assertThatThrownBy(this::peek)
                .isInstanceOfSatisfying(
                        BrokerException.class, e -> assertThat(e.reason()).isEqualTo(ErrorReasons.PRECONDITION_FAILED));
        verify(mocks.channel, never()).basicGet(anyString(), anyBoolean());
    }

    /** {@code none}: no consent needed; {@code consent}: only with it; {@code never}: refused in any case. */
    @ParameterizedTest
    @CsvSource(textBlock = """
                    3.13, ,   ,   none
                    3.13, 20, ,   consent
                    3.13, -1, ,   never
                    3.13, 20, -1, never
                    3.13, 0,  ,   never
                    4.2,  ,   ,   consent
                    4.2,  20, ,   consent
                    4.2,  -1, ,   none
                    4.2,  -1, 5,  consent
                    4.2,  0,  ,   never
                    4.4,  ,   ,   none
                    4.4,  3,  ,   none
                    4.4,  0,  ,   consent
                    """)
    void theLimitAndTheReleaseDecide(String version, Integer argument, Integer policy, String answer)
            throws IOException {
        release(version);
        messages(1, 1);
        mocks.info("{\"type\":\"quorum\",\"arguments\":{" + (argument == null ? "" : "\"x-delivery-limit\":" + argument)
                + "},\"effective_policy_definition\":{" + (policy == null ? "" : "\"delivery-limit\":" + policy)
                + "}}");

        if (answer.equals("none")) {
            assertThat(peek().effects()).containsExactlyInAnyOrder(PeekEffect.REDELIVERED, PeekEffect.DELIVERY_COUNTED);
            return;
        }
        boolean never = answer.equals("never");
        assertThatThrownBy(this::peek)
                .isInstanceOfSatisfying(
                        BrokerException.class,
                        e -> assertThat(e.reason())
                                .isEqualTo(
                                        never ? ErrorReasons.PRECONDITION_FAILED : ErrorReasons.EFFECT_NOT_ACCEPTED));
        verify(mocks.channel, never()).basicGet(anyString(), anyBoolean());
        if (never) {
            assertThatThrownBy(() -> peek(PeekEffect.values())).isInstanceOf(BrokerException.class);
            verify(mocks.channel, never()).basicGet(anyString(), anyBoolean());
        } else {
            assertThat(peek(PeekEffect.DELIVERY_LIMIT_USED).effects()).contains(PeekEffect.DELIVERY_LIMIT_USED);
        }
    }

    /** Without the policies nobody knows the delivery limit, and a classic queue has none. */
    @Test
    void aQuorumQueueWhoseLimitIsNotKnownIsRefusedAlways() throws IOException {
        release("4.2");
        messages(1, 1);
        mocks.info("{\"type\":\"quorum\"}");

        assertThatThrownBy(() -> peek(PeekEffect.values()))
                .isInstanceOfSatisfying(
                        BrokerException.class, e -> assertThat(e.reason()).isEqualTo(ErrorReasons.PRECONDITION_FAILED));
        verify(mocks.channel, never()).basicGet(anyString(), anyBoolean());

        kind = "rabbitmq.classic-queue";
        mocks.info("{\"type\":\"classic\"}");
        assertThat(peek().messages()).hasSize(1);
    }

    @Test
    void messagesAreGivenBackTogetherAfterTheLastOne() throws IOException {
        release("4.4");
        mocks.info("{\"type\":\"quorum\",\"effective_policy_definition\":{}}");
        messages(9, 1);

        PeekResult peek = peek();

        assertThat(peek.messages()).hasSize(5);
        assertThat(peek.behind()).isEqualTo(Count.estimate(4));
        verify(mocks.channel).basicNack(5, true, true);
    }

    @Test
    void largeMessagesEndThePeekEarly() throws IOException {
        release("4.4");
        kind = "rabbitmq.classic-queue";
        mocks.info("{\"type\":\"classic\",\"effective_policy_definition\":{}}");
        messages(9, 9 * MIB);

        assertThat(peek().messages()).hasSize(2);
        verify(mocks.channel).basicNack(2, true, true);
    }

    @Test
    void aLinkLostWhileMessagesAreShownIsADelivery() throws IOException {
        release("4.4");
        mocks.info("{\"type\":\"quorum\",\"effective_policy_definition\":{}}");
        when(mocks.channel.basicGet(anyString(), anyBoolean()))
                .thenReturn(
                        new GetResponse(new Envelope(1, false, "", "q"), new AMQP.BasicProperties(), new byte[1], 3))
                .thenThrow(new IOException("reset"));

        PeekResult peek = peek();

        assertThat(peek.messages()).hasSize(1);
        assertThat(peek.behind()).isInstanceOf(Count.Unavailable.class);
        assertThat(peek.effects()).contains(PeekEffect.DELIVERY_LIMIT_USED);
    }

    @Test
    void aSilentBrokerEndsAtTheDeadlineAndWhatComesLaterIsGivenBack() throws IOException {
        release("4.4");
        mocks.info("{\"type\":\"quorum\",\"effective_policy_definition\":{}}");
        CountDownLatch answer = new CountDownLatch(1);
        when(mocks.channel.basicGet(anyString(), anyBoolean())).thenAnswer(call -> {
            answer.await();
            return new GetResponse(new Envelope(1, false, "", "q"), new AMQP.BasicProperties(), new byte[1], 3);
        });

        assertThatThrownBy(() -> peek(5, Duration.ofMillis(200)))
                .isInstanceOfSatisfying(
                        BrokerException.class, e -> assertThat(e.status()).isEqualTo(Status.DEADLINE_EXCEEDED));
        verify(mocks.channel, never()).basicNack(anyLong(), anyBoolean(), anyBoolean());

        answer.countDown();
        verify(mocks.channel, timeout(5_000)).basicNack(1, true, true);
        verify(mocks.connections).connection(any(), any());
    }
}
