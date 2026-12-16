package io.github.sudoitir.openbroker.activemq.internal.messaging;

import io.github.sudoitir.openbroker.activemq.ActiveMqKinds;
import io.github.sudoitir.openbroker.activemq.internal.Refusals;
import io.github.sudoitir.openbroker.activemq.internal.openwire.DestinationNames;
import io.github.sudoitir.openbroker.messaging.SendTarget;
import io.github.sudoitir.openbroker.model.ResourceId;
import jakarta.jms.Destination;
import java.util.Optional;

/** Where a send goes: a queue, or a topic, resolved from the SDK's target with the destination's name checked. */
final class Targets {

    /**
     * @param resource the queue or topic
     * @param destination the client's destination for it
     * @param subscription the queue when the target is one, for telemetry
     */
    record Resolved(ResourceId resource, Destination destination, Optional<ResourceId> subscription) {}

    private Targets() {}

    static Resolved resolve(SendTarget target) {
        return switch (target) {
            case SendTarget.ToSubscription s -> {
                requireQueue(s.subscription());
                yield new Resolved(
                        s.subscription(), DestinationNames.queue(s.subscription()), Optional.of(s.subscription()));
            }
            case SendTarget.ToDestination d -> {
                if (d.routingKey().isPresent() || d.partition().isPresent()) {
                    throw Refusals.invalid("ActiveMQ Classic routes by destination name only: a routing key or a"
                            + " partition is not accepted.");
                }
                ResourceId id = d.destination();
                if (id.kind().equals(ActiveMqKinds.QUEUE)) {
                    yield new Resolved(id, DestinationNames.queue(id), Optional.of(id));
                }
                if (id.kind().equals(ActiveMqKinds.TOPIC)) {
                    yield new Resolved(id, DestinationNames.topic(id), Optional.empty());
                }
                throw Refusals.invalid(
                        "ActiveMQ Classic takes messages on a queue or a topic, not on " + id.kind() + ".");
            }
        };
    }

    /** The queue {@code id} names, or {@code INVALID_ARGUMENT}: only a queue is read from. */
    static void requireQueue(ResourceId id) {
        if (!id.kind().equals(ActiveMqKinds.QUEUE)) {
            throw Refusals.invalid("ActiveMQ Classic reads messages from a queue; " + id.kind() + " has none.");
        }
    }
}
