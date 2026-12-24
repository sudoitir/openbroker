package io.github.sudoitir.openbroker.rabbitmq.admin;

import io.github.sudoitir.openbroker.ErrorReasons;
import io.github.sudoitir.openbroker.model.ResourceId;
import java.util.Optional;
import tools.jackson.databind.JsonNode;

/**
 * Whether a queue is the kind that its id says. The broker knows a queue by its name alone and does what it is asked with
 * any type, while how to ask, and what an answer is worth, depends on the type.
 */
public final class QueueKinds {

    private QueueKinds() {}

    /** Why {@code id} is not taken for what it says it is, if so. A type that is not known is another one. */
    public static Optional<String> otherType(String role, ResourceId id, String type) {
        return id.kind().value().equals("rabbitmq." + type + (type.equals("stream") ? "" : "-queue"))
                ? Optional.empty()
                : Optional.of("The " + role + " is named as a " + id.kind().value()
                        + ", and the broker says its type is " + (type.isEmpty() ? "unknown" : type) + ".");
    }

    /** Refuses {@code id} when management's JSON says that the queue is of another type. */
    public static void require(ResourceId id, JsonNode queue) {
        otherType("queue " + id.name(), id, queue.path("type").asString("")).ifPresent(why -> {
            throw RabbitMqErrors.precondition(ErrorReasons.PRECONDITION_FAILED, why);
        });
    }
}
