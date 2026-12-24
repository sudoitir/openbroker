package io.github.sudoitir.openbroker.access;

import io.github.sudoitir.openbroker.Incubating;
import java.util.Objects;

/**
 * Something an account may or may not be able to do on a cluster. Open: standard capabilities are
 * constants here, and a driver adds its own under its system's namespace.
 */
public record Capability(String id) {

    /** Reading resources and metrics. */
    public static final Capability MANAGEMENT_READ = new Capability("management.read");
    /** Creating, changing and deleting resources. */
    public static final Capability MANAGEMENT_WRITE = new Capability("management.write");
    /** Subscribing to notifications. */
    public static final Capability NOTIFICATIONS = new Capability("notifications");
    /** Browsing messages. */
    public static final Capability BROWSE = new Capability("messages.browse");
    /** Peeking at messages: taking them and giving them back. */
    @Incubating
    public static final Capability PEEK = new Capability("messages.peek");
    /** Sending messages. */
    public static final Capability SEND = new Capability("messages.send");
    /** Receiving messages through the transport. */
    public static final Capability RECEIVE = new Capability("messages.receive");
    /** Moving a single message to another destination. */
    public static final Capability MOVE_MESSAGES = new Capability("messages.move");
    /** Moving the first messages of a subscription, up to a maximum. */
    @Incubating
    public static final Capability MOVE_FIRST_MESSAGES = new Capability("messages.move-first");
    /** Copying a single message to another destination. */
    public static final Capability COPY_MESSAGES = new Capability("messages.copy");
    /** Deleting a single message. */
    public static final Capability DELETE_MESSAGES = new Capability("messages.delete");

    public Capability {
        Objects.requireNonNull(id, "id");
    }

    @Override
    public String toString() {
        return id;
    }
}
