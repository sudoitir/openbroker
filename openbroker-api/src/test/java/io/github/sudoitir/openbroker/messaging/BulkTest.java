package io.github.sudoitir.openbroker.messaging;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.sudoitir.openbroker.model.PartitionId;
import io.github.sudoitir.openbroker.model.ResourceId;
import io.github.sudoitir.openbroker.model.Shard;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import org.junit.jupiter.api.Test;

class BulkTest {

    private static final MessageRef REF =
            new MessageRef(ResourceId.of("tck.queue", "orders"), Shard.partition(PartitionId.of("0")), "1");

    @Test
    void aSelectionHasNoMaximumUnlessItIsGiven() {
        assertThat(new Selection.All(Optional.empty()).maximum()).isEmpty();
        assertThat(new Selection.ByFilter(MessageFilter.portable("a = 1"), Optional.empty()).maximum())
                .isEmpty();
        assertThat(new Selection.ById(Set.of(REF)).maximum()).isEmpty();
        assertThat(Selection.first(5)).isEqualTo(new Selection.All(Optional.empty(), OptionalLong.of(5)));
        assertThat(Selection.first(5).maximum()).hasValue(5);
    }

    @Test
    void aMaximumIsPositive() {
        assertThatThrownBy(() -> Selection.first(0)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void anOutcomeOfNamedMessagesIsAccountedFor() {
        BulkOutcome all = BulkOutcome.accounted(3, List.of(), "", false);
        assertThat(all.end()).isEqualTo(BulkEnd.COMPLETE);
        assertThat(all.left()).isEqualTo(Count.exact(0));
        assertThat(all.unknown()).isZero();
        assertThat(all.mayRepeat()).isFalse();

        BulkOutcome some = BulkOutcome.accounted(2, List.of(REF), "gone", true);
        assertThat(some.end()).isEqualTo(BulkEnd.PARTIAL);
        assertThat(some.left()).isEqualTo(Count.exact(1));
        assertThat(some.mayRepeat()).isTrue();
    }

    /** A driver written before the question was asked has not answered it with "no". */
    @Test
    @SuppressWarnings("deprecation")
    void anOutcomeThatDoesNotSayIsNotKnownToBeSafe() {
        assertThat(BulkOutcome.of(3).mayRepeat()).isTrue();
        assertThat(new BulkOutcome(2, List.of(REF), "gone").mayRepeat()).isTrue();
    }

    @Test
    void aPreviewIsRefusedByAnyNoticeThatRefuses() {
        BulkNotice note = new BulkNotice(BulkNotice.EXPIRY_RESTARTS, false, "note");
        BulkNotice refusal = new BulkNotice(BulkNotice.TARGET_LIMIT, true, "full");
        assertThat(preview(note).refused()).isFalse();
        assertThat(preview(note, refusal).refused()).isTrue();
    }

    private static BulkPreview preview(BulkNotice... notices) {
        return new BulkPreview(Count.exact(1), Optional.empty(), Guarantee.AT_LEAST_ONCE, "promise", List.of(notices));
    }
}
