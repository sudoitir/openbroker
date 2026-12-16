package io.github.sudoitir.openbroker.messaging;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatNullPointerException;

import io.github.sudoitir.openbroker.access.Remedy;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.Test;

class BrowsePageTest {

    private static final Total EXACT = new Total(Denominator.ALL, Count.exact(3));
    private static final Remedy WIDEN = new Remedy("Raise the browse window.", "<policyEntry/>", "application/xml");

    @Test
    void theThreeArgumentPageIsNotBounded() {
        BrowsePage page = new BrowsePage(List.of(), Optional.empty(), EXACT);

        assertThat(page.bound()).isEmpty();
        assertThat(page).isEqualTo(new BrowsePage(List.of(), Optional.empty(), EXACT, Optional.empty()));
    }

    @Test
    void aBoundCarriesItsReasonAndRemedy() {
        BrowseBound bound = new BrowseBound("The broker browses at most 400 messages.", Optional.of(WIDEN));

        BrowsePage page = new BrowsePage(List.of(), Optional.empty(), EXACT, Optional.of(bound));

        assertThat(page.bound()).contains(bound);
        assertThat(page.bound().orElseThrow().remedy()).contains(WIDEN);
    }

    @Test
    void theMessagesAreCopied() {
        List<Message> messages = new ArrayList<>();
        BrowsePage page = new BrowsePage(messages, Optional.empty(), EXACT);

        assertThat(page.messages()).isNotSameAs(messages).isUnmodifiable();
    }

    @Test
    void nullsAreRefused() {
        assertThatNullPointerException()
                .isThrownBy(() -> new BrowsePage(List.of(), Optional.empty(), EXACT, null))
                .withMessage("bound");
        assertThatNullPointerException()
                .isThrownBy(() -> new BrowseBound(null, Optional.empty()))
                .withMessage("reason");
        assertThatNullPointerException()
                .isThrownBy(() -> new BrowseBound("reason", null))
                .withMessage("remedy");
    }
}
