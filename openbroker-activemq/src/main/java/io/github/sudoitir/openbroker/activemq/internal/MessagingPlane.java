package io.github.sudoitir.openbroker.activemq.internal;

import io.github.sudoitir.openbroker.access.Assessment;
import io.github.sudoitir.openbroker.access.Capability;
import io.github.sudoitir.openbroker.messaging.Messages;
import io.github.sudoitir.openbroker.messaging.Transport;
import io.github.sudoitir.openbroker.model.ResourceId;
import java.util.Optional;

/** What a connection asks of the messaging plane, which works over OpenWire whether or not management does. */
public interface MessagingPlane extends AutoCloseable {

    /** Browse, count, send and message actions. */
    Messages messages();

    /** The messaging client. */
    Transport transport();

    /**
     * The assessment of a messaging capability ({@code BROWSE}, {@code SEND} or {@code RECEIVE}), judged from the data
     * endpoint alone; empty for any other capability.
     */
    Optional<Assessment> assess(Capability capability, Optional<ResourceId> resource);

    /** Closes every link the plane opened. */
    @Override
    void close();
}
