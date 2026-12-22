package io.github.sudoitir.openbroker.support.messaging;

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
public final class HandBack {

    private HandBack() {}

    /**
     * Settles {@code message}, and hands it back as a failed delivery when that fails on a link that still holds it.
     *
     * @throws BrokerException why it could not be settled, whether or not it was handed back
     */
    public static void settle(BiConsumer<Message, Disposition> receiver, Message message, Disposition disposition) {
        try {
            receiver.accept(message, disposition);
        } catch (BrokerException e) {
            if (!ErrorReasons.DELIVERY_STALE.equals(e.reason())) {
                try {
                    receiver.accept(message, new Disposition.Release(Optional.empty(), true));
                } catch (BrokerException again) {
                    e.addSuppressed(again);
                }
            }
            throw e;
        }
    }
}
