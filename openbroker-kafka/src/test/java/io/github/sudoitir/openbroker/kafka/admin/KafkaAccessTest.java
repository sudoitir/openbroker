package io.github.sudoitir.openbroker.kafka.admin;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.sudoitir.openbroker.access.Assessment;
import io.github.sudoitir.openbroker.access.Capability;
import org.junit.jupiter.api.Test;

class KafkaAccessTest {

    @Test
    void copyIsNotTriedAndMoveAndDeleteAreUnavailableWithTheLogsReason() {
        var verbs = KafkaAccess.messageVerbs("Not tried: the first real call settles it.");

        assertThat(verbs.get(Capability.COPY_MESSAGES).status()).isEqualTo(Assessment.Status.UNKNOWN);
        assertThat(verbs.get(Capability.COPY_MESSAGES).reason()).startsWith("Not tried");
        for (Capability removing : new Capability[] {Capability.MOVE_MESSAGES, Capability.DELETE_MESSAGES}) {
            assertThat(verbs.get(removing).status()).isEqualTo(Assessment.Status.UNAVAILABLE);
            assertThat(verbs.get(removing).reason())
                    .contains("cannot be removed")
                    .contains("Copy it to another topic");
        }
    }
}
