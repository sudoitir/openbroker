package io.github.sudoitir.openbroker.kafka.admin;

import io.github.sudoitir.openbroker.ErrorReasons;
import io.github.sudoitir.openbroker.Status;
import io.github.sudoitir.openbroker.access.Assessment;
import io.github.sudoitir.openbroker.access.Capability;
import io.github.sudoitir.openbroker.support.Deadlines;

/** Refuses a request the brokers' API table says some broker cannot serve, before anything is sent (ADR-0051). */
final class Needs {

    private Needs() {}

    /** Throws {@code UNIMPLEMENTED/UNSUPPORTED_VERSION} naming the release that has {@code capability}, when it is lacking. */
    static void require(Context context, Capability capability) {
        for (ApiRequirements.Requirement requirement : ApiRequirements.ALL) {
            if (!requirement.capability().equals(capability)) {
                continue;
            }
            ClusterApis table = context.cluster()
                    .apis(
                            context.admin(),
                            context.await(),
                            Deadlines.current(context.cluster().options()));
            Assessment assessment = context.cluster().decidedBy(requirement, table);
            if (assessment.status() == Assessment.Status.UNAVAILABLE) {
                throw KafkaErrors.refused(Status.UNIMPLEMENTED, ErrorReasons.UNSUPPORTED_VERSION, assessment.reason());
            }
        }
    }
}
