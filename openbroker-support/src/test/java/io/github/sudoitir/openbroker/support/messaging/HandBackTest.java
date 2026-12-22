package io.github.sudoitir.openbroker.support.messaging;

import static io.github.sudoitir.openbroker.support.messaging.Fakes.NODE;
import static io.github.sudoitir.openbroker.support.messaging.Fakes.delivered;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.sudoitir.openbroker.BrokerException;
import io.github.sudoitir.openbroker.Dispatch;
import io.github.sudoitir.openbroker.ErrorInfo;
import io.github.sudoitir.openbroker.ErrorReasons;
import io.github.sudoitir.openbroker.Status;
import io.github.sudoitir.openbroker.messaging.Disposition;
import io.github.sudoitir.openbroker.messaging.Message;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.Test;

class HandBackTest {

    private static final Message MESSAGE = delivered("1", null, 1);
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
    void aMessageThatCannotBeSettledIsHandedBackAsAFailedDelivery() {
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

        assertThat(settled).containsExactly(REJECT, new Disposition.Release(Optional.empty(), true));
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
