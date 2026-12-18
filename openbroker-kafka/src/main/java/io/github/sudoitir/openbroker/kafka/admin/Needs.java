package io.github.sudoitir.openbroker.kafka.admin;

import io.github.sudoitir.openbroker.ErrorReasons;
import io.github.sudoitir.openbroker.Status;
import io.github.sudoitir.openbroker.access.Assessment;
import io.github.sudoitir.openbroker.access.Capability;
import io.github.sudoitir.openbroker.support.Deadlines;
import java.util.Optional;

/** Refuses a request the brokers' API table says some broker cannot serve, before anything is sent (ADR-0051). */
final class Needs {

    private Needs() {}

    /**
     * The assessment that says {@code capability} is lacking: one decided earlier on this connection (a broker's own
     * refusal included), else the one the API table gives. Empty when the capability is present or not known to be
     * lacking.
     */
    static Optional<Assessment> lacking(Context context, Capability capability) {
        Optional<Assessment> decided = context.cluster().decided(capability);
        if (decided.isPresent()) {
            return decided.filter(a -> a.status() == Assessment.Status.UNAVAILABLE);
        }
        for (ApiRequirements.Requirement requirement : ApiRequirements.ALL) {
            if (requirement.capability().equals(capability)) {
                ClusterApis table = context.cluster()
                        .apis(
                                context.admin(),
                                context.await(),
                                Deadlines.current(context.cluster().options()));
                return Optional.of(context.cluster().decidedBy(requirement, table))
                        .filter(a -> a.status() == Assessment.Status.UNAVAILABLE);
            }
        }
        return Optional.empty();
    }

    /** Throws {@code UNIMPLEMENTED/UNSUPPORTED_VERSION} naming the release that has {@code capability}, when it is lacking. */
    static void require(Context context, Capability capability) {
        lacking(context, capability).ifPresent(assessment -> {
            throw KafkaErrors.refused(Status.UNIMPLEMENTED, ErrorReasons.UNSUPPORTED_VERSION, assessment.reason());
        });
    }
}
