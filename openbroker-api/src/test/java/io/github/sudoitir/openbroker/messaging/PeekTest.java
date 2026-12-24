package io.github.sudoitir.openbroker.messaging;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.Test;

class PeekTest {

    @Test
    void aPeekIsSmallAndAcceptsNothingUnlessToldTo() {
        assertThat(new PeekRequest(PeekRequest.MAX_MESSAGES, 0).accepted()).isEmpty();
        assertThatIllegalArgumentException().isThrownBy(() -> new PeekRequest(0, 1));
        assertThatIllegalArgumentException().isThrownBy(() -> new PeekRequest(PeekRequest.MAX_MESSAGES + 1, 1));
        assertThatIllegalArgumentException().isThrownBy(() -> new PeekRequest(1, -1));
    }

    @Test
    void aResultNamesItsEffects() {
        PeekResult result = new PeekResult(List.of(), Count.exact(0), Set.of(PeekEffect.DELAYED));
        assertThat(result.effects()).containsExactly(PeekEffect.DELAYED);
    }
}
