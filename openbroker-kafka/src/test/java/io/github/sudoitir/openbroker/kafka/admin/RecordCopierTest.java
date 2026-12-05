package io.github.sudoitir.openbroker.kafka.admin;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.sudoitir.openbroker.BrokerException;
import io.github.sudoitir.openbroker.Status;
import io.github.sudoitir.openbroker.messaging.MessageRef;
import io.github.sudoitir.openbroker.messaging.Selection;
import io.github.sudoitir.openbroker.model.PartitionId;
import io.github.sudoitir.openbroker.model.ResourceId;
import io.github.sudoitir.openbroker.model.Shard;
import java.util.HashSet;
import java.util.Optional;
import java.util.Set;
import org.junit.jupiter.api.Test;

class RecordCopierTest {

    private static final ResourceId SOURCE = ResourceId.of("kafka.topic", "orders");

    private static MessageRef ref(int partition, long offset) {
        return new MessageRef(
                SOURCE, Shard.partition(PartitionId.of(String.valueOf(partition))), String.valueOf(offset));
    }

    @Test
    void aSelectionByFilterOrOfEverythingIsRefused() {
        assertThatThrownBy(() -> RecordCopier.byId(new Selection.All(Optional.empty())))
                .isInstanceOfSatisfying(
                        BrokerException.class, e -> assertThat(e.status()).isEqualTo(Status.UNIMPLEMENTED));
    }

    @Test
    void moreThanAThousandReferencesAreRefused() {
        Set<MessageRef> refs = new HashSet<>();
        for (int i = 0; i <= RecordCopier.MAX_REFS; i++) {
            refs.add(ref(0, i));
        }

        assertThatThrownBy(() -> RecordCopier.byId(new Selection.ById(refs)))
                .isInstanceOfSatisfying(
                        BrokerException.class, e -> assertThat(e.status()).isEqualTo(Status.INVALID_ARGUMENT));
    }

    @Test
    void aThousandReferencesAreAccepted() {
        Set<MessageRef> refs = new HashSet<>();
        for (int i = 0; i < RecordCopier.MAX_REFS; i++) {
            refs.add(ref(0, i));
        }

        assertThat(RecordCopier.byId(new Selection.ById(refs)).refs()).hasSize(1000);
    }

    @Test
    void referencesAreGroupedByPartitionInOffsetOrder() {
        var grouped = RecordCopier.group(Set.of(ref(1, 9), ref(0, 5), ref(1, 2), ref(0, 1)), Optional.empty());

        assertThat(grouped.keySet()).containsExactly(0, 1);
        assertThat(grouped.get(0)).containsExactly(1L, 5L);
        assertThat(grouped.get(1)).containsExactly(2L, 9L);
    }

    @Test
    void aPartitionSourceRefusesAReferenceToAnotherPartition() {
        assertThatThrownBy(() -> RecordCopier.group(Set.of(ref(0, 1), ref(1, 2)), Optional.of(0)))
                .isInstanceOfSatisfying(
                        BrokerException.class, e -> assertThat(e.status()).isEqualTo(Status.INVALID_ARGUMENT));
    }
}
