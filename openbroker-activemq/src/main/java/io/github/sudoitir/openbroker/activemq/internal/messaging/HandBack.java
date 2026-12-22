package io.github.sudoitir.openbroker.activemq.internal.messaging;

import io.github.sudoitir.openbroker.BrokerException;
import io.github.sudoitir.openbroker.ErrorReasons;
import io.github.sudoitir.openbroker.messaging.Disposition;
import io.github.sudoitir.openbroker.messaging.Message;
import java.util.Optional;
import java.util.function.BiConsumer;

/**
 * Settling for a lane that holds one message at a time. One it can neither settle nor hand back would stop it for good, as a
 * rejected message does whose dead-letter target is full.
 */
final class HandBack {

    private HandBack() {}

    /**
     * Settles {@code message}, and hands it back when that fails on a link that still holds it. This is not the message's
     * fault, so it counts no delivery where the system can tell. The failure is thrown whether or not it was handed back.
     */
    static void settle(BiConsumer<Message, Disposition> receiver, Message message, Disposition disposition) {
        try {
            receiver.accept(message, disposition);
        } catch (RuntimeException e) {
            if (!(e instanceof BrokerException b) || !ErrorReasons.DELIVERY_STALE.equals(b.reason())) {
                try {
                    receiver.accept(message, new Disposition.Release(Optional.empty(), false));
                } catch (RuntimeException again) {
                    e.addSuppressed(again);
                }
            }
            throw e;
        }
    }
}
