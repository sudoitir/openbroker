package io.github.sudoitir.openbroker.activemq.internal.openwire;

import io.github.sudoitir.openbroker.BrokerException;
import io.github.sudoitir.openbroker.activemq.ActiveMqKinds;
import io.github.sudoitir.openbroker.activemq.internal.Names;
import io.github.sudoitir.openbroker.activemq.internal.Refusals;
import io.github.sudoitir.openbroker.model.KindId;
import io.github.sudoitir.openbroker.model.ResourceId;
import org.apache.activemq.command.ActiveMQQueue;
import org.apache.activemq.command.ActiveMQTopic;

/**
 * Destinations built from names that are checked first. The client's destination constructors parse a name: {@code ,}
 * makes a composite destination, {@code ?} carries consumer options, and a {@code *} or {@code >} segment is a
 * wildcard that would read every queue it matches. Each is refused before it reaches a constructor.
 */
public final class DestinationNames {

    private DestinationNames() {}

    /**
     * The queue {@code id} names.
     *
     * @throws BrokerException {@code INVALID_ARGUMENT}, request not sent, when {@code id} is not an ActiveMQ queue or
     *     its name is not plain
     */
    public static ActiveMQQueue queue(ResourceId id) {
        return new ActiveMQQueue(plain(id, ActiveMqKinds.QUEUE, "queue"));
    }

    /** The topic {@code id} names. */
    public static ActiveMQTopic topic(ResourceId id) {
        return new ActiveMQTopic(plain(id, ActiveMqKinds.TOPIC, "topic"));
    }

    /** The queue named {@code name}, checked as a queue name is. */
    public static ActiveMQQueue queue(String name) {
        return new ActiveMQQueue(plain("queue", name));
    }

    private static String plain(ResourceId id, KindId kind, String what) {
        if (!id.kind().equals(kind)) {
            throw Refusals.invalid("Expected an " + kind + " " + what + ", not " + id.kind() + ".");
        }
        return plain(what, id.name());
    }

    /** {@code name}, when it is one destination and no wildcard. */
    static String plain(String what, String name) {
        Names.requireSimple(what, name);
        for (String segment : name.split("\\.", -1)) {
            if (segment.equals("*") || segment.equals(">")) {
                throw Refusals.invalid("A " + what + " name cannot have a '*' or '>' segment: ActiveMQ Classic reads it"
                        + " as a wildcard over several destinations.");
            }
        }
        return name;
    }
}
