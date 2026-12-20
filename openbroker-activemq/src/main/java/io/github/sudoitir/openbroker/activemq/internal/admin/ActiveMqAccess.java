package io.github.sudoitir.openbroker.activemq.internal.admin;

import io.github.sudoitir.openbroker.BrokerException;
import io.github.sudoitir.openbroker.Deadline;
import io.github.sudoitir.openbroker.ErrorReasons;
import io.github.sudoitir.openbroker.access.Access;
import io.github.sudoitir.openbroker.access.AccessSnapshot;
import io.github.sudoitir.openbroker.access.Assessment;
import io.github.sudoitir.openbroker.access.Capability;
import io.github.sudoitir.openbroker.access.Remedy;
import io.github.sudoitir.openbroker.activemq.ActiveMqRemedies;
import io.github.sudoitir.openbroker.activemq.internal.MessagingPlane;
import io.github.sudoitir.openbroker.activemq.internal.jolokia.JolokiaErrors;
import io.github.sudoitir.openbroker.model.ResourceId;
import io.github.sudoitir.openbroker.support.Deadlines;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * What the accounts can do. Management is judged by one read of the live broker; sending, receiving and
 * browsing are judged from the data endpoint alone, so a broker whose console is locked still messages.
 */
public final class ActiveMqAccess implements Access {

    private final Cluster cluster;
    private final MessagingPlane messaging;

    ActiveMqAccess(Cluster cluster, MessagingPlane messaging) {
        this.cluster = cluster;
        this.messaging = messaging;
    }

    @Override
    public Assessment check(Capability capability, Optional<ResourceId> resource) {
        Optional<Assessment> data = messaging.assess(capability, resource);
        return data.isPresent() ? data.get() : probe().of(capability);
    }

    @Override
    public AccessSnapshot probe() {
        Map<Capability, Assessment> out = new LinkedHashMap<>();
        Assessment read = managementRead(cluster);
        out.put(Capability.MANAGEMENT_READ, read);
        boolean reachable = read.status() == Assessment.Status.AVAILABLE;
        Assessment write = reachable
                ? new Assessment(
                        Assessment.Status.UNKNOWN,
                        "A management write is never tried to find out. The Jolokia policy can allow single"
                                + " operations; the next write settles it.",
                        Optional.of(ActiveMqRemedies.JOLOKIA_OPERATIONS))
                : Assessment.unavailable(
                        "Management writes go through the console, which is not available.", read.remedy());
        out.put(Capability.MANAGEMENT_WRITE, write);
        out.put(
                Capability.NOTIFICATIONS,
                reachable ? Assessment.available("Changes are read by polling the console's listings.") : read);
        for (Capability c : new Capability[] {Capability.BROWSE, Capability.SEND, Capability.RECEIVE}) {
            out.put(
                    c,
                    messaging
                            .assess(c, Optional.empty())
                            .orElseGet(() -> Assessment.unknown("Judged from the data endpoint when it is used.")));
        }
        Assessment action = reachable
                ? Assessment.unknown("Moving, copying and deleting messages are management operations; the first"
                        + " one settles whether the policy allows them.")
                : Assessment.unavailable(
                        "Moving, copying and deleting messages go through management, which is not available.",
                        read.remedy());
        for (Capability c :
                new Capability[] {Capability.MOVE_MESSAGES, Capability.COPY_MESSAGES, Capability.DELETE_MESSAGES}) {
            out.put(c, action);
        }
        return new AccessSnapshot(out, cluster.options().clock().instant());
    }

    /** Whether the live broker's management answers, and the remedy when it does not. */
    static Assessment managementRead(Cluster cluster) {
        Deadline deadline = Deadlines.current(cluster.options());
        List<Cluster.Live> lives = cluster.live(deadline, cluster.nodes());
        if (lives.stream().anyMatch(l -> l.management() != null)) {
            return Assessment.available("A read of the live broker's attributes succeeded.");
        }
        return fromFailure(lives.getFirst().failure());
    }

    static Assessment fromFailure(BrokerException e) {
        Optional<Remedy> remedy = JolokiaErrors.remedy(e);
        boolean known = remedy.isPresent() || ErrorReasons.CREDENTIALS_REJECTED.equals(e.reason());
        return known
                ? Assessment.unavailable(e.getMessage(), remedy)
                : Assessment.unknown("The broker could not be read: " + e.getMessage());
    }
}
