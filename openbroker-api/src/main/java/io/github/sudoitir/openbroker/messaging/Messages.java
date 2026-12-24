package io.github.sudoitir.openbroker.messaging;

import io.github.sudoitir.openbroker.BrokerException;
import io.github.sudoitir.openbroker.Dispatch;
import io.github.sudoitir.openbroker.ErrorInfo;
import io.github.sudoitir.openbroker.ErrorReasons;
import io.github.sudoitir.openbroker.Incubating;
import io.github.sudoitir.openbroker.Partial;
import io.github.sudoitir.openbroker.Status;
import io.github.sudoitir.openbroker.model.ResourceId;
import io.github.sudoitir.openbroker.model.Scope;
import java.util.Map;
import java.util.Optional;

/** Reading and acting on the messages a subscription holds. */
public interface Messages {

    /** Reads messages without consuming them. */
    BrowsePage browse(ResourceId subscription, Scope scope, BrowseRequest request);

    /**
     * Shows the first messages of a subscription on a system that cannot browse it: takes them and gives them back at
     * once. That leaves marks, which the result names, and meanwhile consumers can get the messages behind them first.
     * Where it can do more, such as use up a delivery that a limit allows, the call fails {@code FAILED_PRECONDITION}
     * with {@link ErrorReasons#EFFECT_NOT_ACCEPTED}, before it takes a message, unless the request accepts it. A
     * connection that is lost while the messages are shown can count as a delivery everywhere.
     *
     * <p>Fails {@code UNIMPLEMENTED} by default: a system that can browse has no need of it.
     */
    @Incubating
    default PeekResult peek(ResourceId subscription, Scope scope, PeekRequest request) {
        throw new BrokerException(
                Status.UNIMPLEMENTED,
                ErrorInfo.of(ErrorReasons.NOT_SUPPORTED),
                Dispatch.NOT_SENT,
                null,
                "This driver does not peek. Where messages can be browsed, browse them.");
    }

    /** How many messages match, and whether the count is exact. */
    Partial<Total> count(ResourceId subscription, Scope scope, Optional<MessageFilter> filter);

    /** The number of messages per value of a field, for triage. */
    Partial<Map<String, Long>> countBy(ResourceId subscription, Scope scope, MessageField field);

    /**
     * Sends one message through the nodes of {@code scope}: the first that holds the target takes it.
     * Where the system routes between nodes itself, the scope only says where to enter.
     */
    SendReceipt send(SendTarget target, Scope scope, OutboundMessage message);

    /** Sends one message through any node. */
    default SendReceipt send(SendTarget target, OutboundMessage message) {
        return send(target, Scope.whole(), message);
    }

    /**
     * What {@link #bulk} would do with the same arguments, without doing it: how many messages, the room in the
     * target, what an interruption means, and what the driver would refuse. Fails {@code UNIMPLEMENTED} for an action
     * the driver cannot preview, which is the default.
     */
    @Incubating
    default BulkPreview preview(ResourceId subscription, Scope scope, Selection selection, MessageAction action) {
        throw new BrokerException(
                Status.UNIMPLEMENTED,
                ErrorInfo.of(ErrorReasons.NOT_SUPPORTED),
                Dispatch.NOT_SENT,
                null,
                "This driver has no preview of a bulk action on messages.");
    }

    /**
     * Applies an action to the selected messages. An action that is interrupted after it handled some messages
     * returns an outcome that says so; it fails only when it handled none.
     */
    Partial<BulkOutcome> bulk(ResourceId subscription, Scope scope, Selection selection, MessageAction action);
}
