package io.github.sudoitir.openbroker.activemq.internal;

import io.github.sudoitir.openbroker.BrokerException;
import io.github.sudoitir.openbroker.access.Assessment;
import io.github.sudoitir.openbroker.messaging.BulkOutcome;
import io.github.sudoitir.openbroker.messaging.MessageAction;
import io.github.sudoitir.openbroker.messaging.MessageRef;
import io.github.sudoitir.openbroker.model.ResourceId;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;

/**
 * What the messaging plane asks of management, with no management type in sight: exact queue depths, whether a queue
 * is a dead-letter queue, and message actions the broker runs itself. Management implements it; messaging only calls
 * it. Every method acts on the serving node, and fails with a {@link BrokerException} ({@code UNAVAILABLE} or {@code
 * FAILED_PRECONDITION}, with the remedy in its message) when management cannot answer.
 */
public interface QueueAdmin {

    /** The exact number of messages in {@code queue}, the broker's {@code QueueSize}. */
    long queueSize(ResourceId queue);

    /**
     * A queue's size and, when the broker says, how many messages it pages in for one browse, read together.
     *
     * @param size the exact number of messages
     * @param browseWindow the broker's browse page size for the queue, or empty when it did not report one
     */
    record Depth(long size, OptionalLong browseWindow) {}

    /** The queue's size and browse window; an admin that cannot read the window reports only the size. */
    default Depth depth(ResourceId queue) {
        return new Depth(queueSize(queue), OptionalLong.empty());
    }

    /** Whether the broker treats {@code queue} as a dead-letter queue. */
    boolean isDeadLetterQueue(ResourceId queue);

    /**
     * Runs {@code action} on each of {@code refs} in {@code queue}, one management call per message. Every message
     * not acted on, gone or refused, is in the outcome's {@code notDone}.
     */
    BulkOutcome actOnIds(ResourceId queue, List<MessageRef> refs, MessageAction action);

    /**
     * Runs {@code action} on the messages of {@code queue} that {@code selector} matches, or on all of them when it is
     * empty, with the broker's own matching operations. The selector is already parsed and bounded by the caller.
     */
    BulkOutcome actOnMatching(ResourceId queue, Optional<String> selector, MessageAction action);

    /** Whether management can answer at all, and when not, why and the remedy. */
    Assessment management();
}
