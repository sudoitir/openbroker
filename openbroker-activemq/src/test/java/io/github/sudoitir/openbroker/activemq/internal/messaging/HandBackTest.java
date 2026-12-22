package io.github.sudoitir.openbroker.activemq.internal.messaging;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.sudoitir.openbroker.BrokerException;
import io.github.sudoitir.openbroker.Dispatch;
import io.github.sudoitir.openbroker.ErrorInfo;
import io.github.sudoitir.openbroker.ErrorReasons;
import io.github.sudoitir.openbroker.NodeId;
import io.github.sudoitir.openbroker.Status;
import io.github.sudoitir.openbroker.messaging.Disposition;
import io.github.sudoitir.openbroker.messaging.Message;
import io.github.sudoitir.openbroker.messaging.MessageBody;
import io.github.sudoitir.openbroker.messaging.MessageHeaders;
import io.github.sudoitir.openbroker.messaging.MessageRef;
import io.github.sudoitir.openbroker.model.ResourceId;
import io.github.sudoitir.openbroker.model.Shard;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import org.junit.jupiter.api.Test;

class HandBackTest {

    private static final NodeId NODE = NodeId.of("n");
    private static final Message MESSAGE = new Message(
            new MessageRef(ResourceId.of("x.queue", "q"), Shard.node(NODE), "1"),
            MessageHeaders.builder().build(),
            Map.of(),
            MessageBody.of(new byte[] {1}),
            Set.of(),
            Map.of());
    private static final Disposition REJECT = new Disposition.Reject(Optional.of("unusable"));

    private final List<Disposition> settled = new ArrayList<>();

    private static BrokerException failure(String reason) {
        return new BrokerException(Status.UNAVAILABLE, ErrorInfo.of(reason), Dispatch.NOT_SENT, NODE, reason);
    }

    @Test
    void aMessageThatCanBeSettledIsSettledOnce() {
        HandBack.settle((m, d) -> settled.add(d), MESSAGE, REJECT);

        assertThat(settled).containsExactly(REJECT);
    }

    @Test
    void aMessageThatCannotBeSettledIsHandedBackWithoutCountingADelivery() {
        BrokerException full = failure(ErrorReasons.UNREACHABLE);

        assertThatThrownBy(() -> HandBack.settle(
                        (m, d) -> {
                            settled.add(d);
                            if (d == REJECT) {
                                throw full;
                            }
                        },
                        MESSAGE,
                        REJECT))
                .isSameAs(full);

        assertThat(settled).containsExactly(REJECT, new Disposition.Release(Optional.empty(), false));
    }

    @Test
    void anUncheckedFailureHandsItBackToo() {
        UncheckedIOException disk = new UncheckedIOException(new IOException("No space left on device"));

        assertThatThrownBy(() -> HandBack.settle(
                        (m, d) -> {
                            settled.add(d);
                            if (d == REJECT) {
                                throw disk;
                            }
                        },
                        MESSAGE,
                        REJECT))
                .isSameAs(disk);

        assertThat(settled).hasSize(2);
    }

    @Test
    void aStaleMessageIsLeftToTheBroker() {
        assertThatThrownBy(() -> HandBack.settle(
                        (m, d) -> {
                            settled.add(d);
                            throw failure(ErrorReasons.DELIVERY_STALE);
                        },
                        MESSAGE,
                        REJECT))
                .isInstanceOf(BrokerException.class);

        assertThat(settled).containsExactly(REJECT);
    }

    @Test
    void theFirstFailureIsTheOneReported() {
        BrokerException first = failure("first");
        BrokerException second = failure("second");

        assertThatThrownBy(() -> HandBack.settle(
                        (m, d) -> {
                            throw d == REJECT ? first : second;
                        },
                        MESSAGE,
                        REJECT))
                .isSameAs(first)
                .hasSuppressedException(second);
    }
}
