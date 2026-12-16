package io.github.sudoitir.openbroker.activemq.internal;

import io.github.sudoitir.openbroker.BrokerException;
import io.github.sudoitir.openbroker.Dispatch;
import io.github.sudoitir.openbroker.ErrorInfo;
import io.github.sudoitir.openbroker.ErrorReasons;
import io.github.sudoitir.openbroker.Status;

/** The failure for a request the driver refuses before sending anything. */
public final class Refusals {

    private Refusals() {}

    /** {@code INVALID_ARGUMENT}, request not sent. */
    public static BrokerException invalid(String message) {
        return new BrokerException(
                Status.INVALID_ARGUMENT, ErrorInfo.of(ErrorReasons.INVALID_ARGUMENT), Dispatch.NOT_SENT, null, message);
    }
}
