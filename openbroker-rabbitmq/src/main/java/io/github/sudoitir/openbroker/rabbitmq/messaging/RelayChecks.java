package io.github.sudoitir.openbroker.rabbitmq.messaging;

import io.github.sudoitir.openbroker.ErrorReasons;
import io.github.sudoitir.openbroker.messaging.BulkNotice;
import io.github.sudoitir.openbroker.model.ResourceId;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;

/** What the settings of two queues would do to messages that move from one to the other: refused, or worth knowing. */
final class RelayChecks {

    private static final String DEAD_LETTER_EXCHANGE = "dead-letter-exchange";

    private final List<BulkNotice> notices = new ArrayList<>();

    List<BulkNotice> notices() {
        return List.copyOf(notices);
    }

    private void refuse(String code, String text) {
        notices.add(new BulkNotice(code, true, text));
    }

    void note(String code, String text) {
        notices.add(new BulkNotice(code, false, text));
    }

    /** Why {@code queue} is not taken for what {@code id} says it is, if so. A type that is not known is another one. */
    static Optional<String> otherType(String role, ResourceId id, QueueSettings queue) {
        String type = queue.type();
        return id.kind().value().equals("rabbitmq." + type + "-queue")
                ? Optional.empty()
                : Optional.of("The " + role + " is named as a " + id.kind().value()
                        + ", and the broker says its type is " + (type.isEmpty() ? "unknown" : type) + ".");
    }

    /** What holds for either queue: it is the kind it is named as, and everything set on it is understood. */
    void either(String role, ResourceId id, QueueSettings queue) {
        otherType(role, id, queue).ifPresent(why -> refuse(ErrorReasons.PRECONDITION_FAILED, why));
        queue.unknown()
                .ifPresent(why -> refuse(
                        ErrorReasons.PRECONDITION_FAILED,
                        "What is set on the " + role + " is not known, so it may drop messages. " + why));
        if (queue.flag("exclusive") || queue.flag("internal")) {
            refuse(ErrorReasons.NOT_SUPPORTED, "The " + role + " belongs to one connection or to the broker itself.");
        }
        List<String> unfamiliar = queue.unfamiliar();
        if (!unfamiliar.isEmpty()) {
            refuse(
                    ErrorReasons.NOT_SUPPORTED,
                    "The " + role
                            + " has settings that this driver does not know, and they may drop or change messages: "
                            + String.join(", ", unfamiliar) + ".");
        }
    }

    void source(QueueSettings queue, OptionalLong deliveryLimit, int consumers) {
        if (queue.flag("auto_delete")) {
            refuse(
                    ErrorReasons.PRECONDITION_FAILED,
                    "The source is deleted with its messages when its last consumer leaves, and the move is one.");
        }
        if (consumers > 0 && queue.values("single-active-consumer").stream().anyMatch(on -> on.asBoolean(false))) {
            refuse(
                    ErrorReasons.HAS_CONSUMERS,
                    "The source gives its messages to one active consumer only, and it has one. Stop its consumers"
                            + " first.");
        } else if (consumers > 0) {
            note(
                    BulkNotice.OTHER_CONSUMERS,
                    "The source has " + consumers + " consumer" + (consumers == 1 ? "" : "s")
                            + ", which take messages at the same time. What they hold is not moved.");
        }
        if (deliveryLimit.isPresent() && deliveryLimit.getAsLong() == 0) {
            refuse(
                    ErrorReasons.PRECONDITION_FAILED,
                    "The source has a delivery limit that allows no second delivery: it would drop or dead-letter every"
                            + " message that an interrupted move gives back. Raise the limit first.");
        } else if (deliveryLimit.isPresent()) {
            note(
                    BulkNotice.DELIVERY_LIMIT,
                    "The source has a delivery limit of " + deliveryLimit.getAsLong()
                            + ". Each interrupted move counts as one delivery of the messages it held.");
        }
        if (queue.dropsOldest() && (queue.has("max-length") || queue.has("max-length-bytes"))) {
            note(
                    BulkNotice.RETURNED_MESSAGES,
                    "The source drops its oldest messages when it is full. When others fill it during the move, a message"
                            + " that is given back can push one out.");
        }
        if (queue.values("delayed-retry-type").stream().anyMatch(type -> !"disabled".equals(type.asString("")))) {
            note(
                    BulkNotice.RETURNED_MESSAGES,
                    "The source has a retry delay: messages that the move gives back can be ready only after it.");
        }
        if (queue.has("federation-upstream")
                || queue.has("federation-upstream-set")
                || queue.has("federation-upstream-pattern")) {
            note(
                    BulkNotice.SOURCE_REFILLS,
                    "The source is federated: while the move takes messages, it can fetch more from another cluster.");
        }
    }

    void target(QueueSettings queue, Duration time) {
        OptionalLong ttl = queue.smallest("message-ttl");
        boolean deadLetters = queue.has(DEAD_LETTER_EXCHANGE);
        if (ttl.isPresent() && ttl.getAsLong() == 0 && !deadLetters) {
            refuse(ErrorReasons.PRECONDITION_FAILED, "The target removes every message at once.");
        } else if (ttl.isPresent()) {
            note(
                    BulkNotice.TARGET_EXPIRES,
                    "The target " + (deadLetters ? "dead-letters" : "removes") + " messages after " + ttl.getAsLong()
                            + " ms.");
        }
        OptionalLong lease = queue.smallest("expires");
        if (lease.isPresent() && lease.getAsLong() < time.toMillis()) {
            refuse(
                    ErrorReasons.PRECONDITION_FAILED,
                    "The target is deleted after " + lease.getAsLong()
                            + " ms without a consumer, which is less than the time of this call.");
        } else if (lease.isPresent()) {
            note(
                    BulkNotice.TARGET_TEMPORARY,
                    "The target is deleted with its messages after " + lease.getAsLong()
                            + " ms without a consumer. Receiving messages does not extend that.");
        }
        if (queue.flag("auto_delete")) {
            note(BulkNotice.TARGET_TEMPORARY, "The target is deleted with its messages when its last consumer leaves.");
        }
    }

    void safety(QueueSettings from, QueueSettings to) {
        if (!to.flag("durable")) {
            note(BulkNotice.SAFETY_REDUCED, "The target is not durable: it is lost when its node restarts.");
        } else if (from.quorum() && !to.quorum()) {
            note(
                    BulkNotice.SAFETY_REDUCED,
                    "The target is a classic queue. It keeps messages on one node, and loses those that are not marked"
                            + " persistent when that node restarts.");
        }
    }

    /** Management has not counted a target that drops its oldest messages, so what is held from it is not known. */
    void unsampled() {
        refuse(
                ErrorReasons.DESTINATION_FULL,
                "The room in the target is not known yet: the broker has not counted what its consumers hold. It does so"
                        + " every few seconds.");
    }

    /**
     * The room in the target.
     *
     * @param none whether it is known that not even one message fits
     * @param less whether it has less room than there are messages to move
     */
    void room(QueueSettings queue, boolean none, boolean less) {
        if (!queue.has("max-length") && !queue.has("max-length-bytes")) {
            return;
        }
        if (!queue.quorum()
                && queue.values("overflow").stream().anyMatch(mode -> "reject-publish-dlx".equals(mode.asString("")))) {
            refuse(
                    ErrorReasons.NOT_SUPPORTED,
                    "The target dead-letters what it refuses, so a message that stays in the source would also be sent"
                            + " elsewhere.");
        } else if (queue.dropsOldest() && less) {
            refuse(
                    ErrorReasons.DESTINATION_FULL,
                    "The target does not have the room, and when it is full it drops its oldest messages without saying"
                            + " so.");
        } else if (queue.dropsOldest()) {
            note(
                    BulkNotice.TARGET_LIMIT,
                    "The target has the room now. When it is full it drops its oldest messages without saying so, so"
                            + " others that publish to it meanwhile can still push messages out.");
        } else if (none) {
            refuse(ErrorReasons.DESTINATION_FULL, "The target is full.");
        } else if (less) {
            note(
                    BulkNotice.TARGET_LIMIT,
                    "The target does not have the room for all of them. The move stops when it is full, and the rest"
                            + " stays in the source.");
        }
    }
}
