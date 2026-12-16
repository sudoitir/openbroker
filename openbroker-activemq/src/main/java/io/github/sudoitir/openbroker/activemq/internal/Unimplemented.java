package io.github.sudoitir.openbroker.activemq.internal;

import io.github.sudoitir.openbroker.BrokerException;
import io.github.sudoitir.openbroker.Dispatch;
import io.github.sudoitir.openbroker.ErrorInfo;
import io.github.sudoitir.openbroker.ErrorReasons;
import io.github.sudoitir.openbroker.Status;

/** The failure for what the driver does not do: unimplemented, {@code NOT_SUPPORTED}, and not sent. */
public final class Unimplemented {

    private Unimplemented() {}

    /** What ActiveMQ Classic cannot do. */
    public static BrokerException of(String what) {
        return failure("ActiveMQ Classic cannot " + what + ".");
    }

    private static BrokerException failure(String message) {
        return new BrokerException(
                Status.UNIMPLEMENTED, ErrorInfo.of(ErrorReasons.NOT_SUPPORTED), Dispatch.NOT_SENT, null, message);
    }
}
