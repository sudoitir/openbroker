package io.github.sudoitir.openbroker.rabbitmq.admin;

import io.github.sudoitir.openbroker.Deadline;
import io.github.sudoitir.openbroker.messaging.Count;
import io.github.sudoitir.openbroker.model.ResourceId;
import tools.jackson.databind.JsonNode;

/**
 * What a queue or stream holds, as far as it can be told now. An exact 0 is the only proof that it is empty.
 *
 * @param ready the messages that a purge would remove
 * @param all those and the ones that consumers hold
 * @param consumers whether the queue is known to have consumers, whose messages may be missing in {@code all}
 * @param asked whether the queue itself was asked, and not only management's last sample
 */
public record QueueDepth(Count ready, Count all, boolean consumers, boolean asked) {

    /** What management's last sample says, which can be from before the last messages: never a proof of anything. */
    public static QueueDepth sampled(JsonNode queue) {
        return new QueueDepth(
                number(queue.path("messages_ready")),
                number(queue.path("messages")),
                queue.path("consumers").asLong(0) > 0,
                false);
    }

    private static Count number(JsonNode number) {
        return number.isNumber()
                ? Count.estimate(number.asLong())
                : Count.unavailable("Management has not counted the messages yet.");
    }

    /** Reads what a queue holds. */
    @FunctionalInterface
    public interface Reader {
        QueueDepth read(ResourceId queue, Deadline deadline);
    }
}
