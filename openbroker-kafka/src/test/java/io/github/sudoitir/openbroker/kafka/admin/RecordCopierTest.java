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
import io.github.sudoitir.openbroker.support.Deadlines;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import org.apache.kafka.common.TopicPartition;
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
        var grouped = RecordCopier.group(
                Set.of(ref(1, 9), ref(0, 5), ref(1, 2), ref(0, 1)), SOURCE, "orders", Optional.empty());

        assertThat(grouped.keySet()).containsExactly(0, 1);
        assertThat(grouped.get(0)).containsExactly(1L, 5L);
        assertThat(grouped.get(1)).containsExactly(2L, 9L);
    }

    @Test
    void aPartitionSourceRefusesAReferenceToAnotherPartition() {
        assertThatThrownBy(() -> RecordCopier.group(Set.of(ref(0, 1), ref(1, 2)), SOURCE, "orders", Optional.of(0)))
                .isInstanceOfSatisfying(
                        BrokerException.class, e -> assertThat(e.status()).isEqualTo(Status.INVALID_ARGUMENT));
    }

    @Test
    void aReferenceToAnotherResourceIsRefused() {
        MessageRef other =
                new MessageRef(ResourceId.of("kafka.topic", "billing"), Shard.partition(PartitionId.of("0")), "1");

        assertThatThrownBy(() -> RecordCopier.group(Set.of(other), SOURCE, "orders", Optional.empty()))
                .isInstanceOfSatisfying(
                        BrokerException.class, e -> assertThat(e.status()).isEqualTo(Status.INVALID_ARGUMENT));
    }

    @Test
    void aPartitionSourceAcceptsReferencesNamingItsTopic() {
        ResourceId partition = ResourceId.of("kafka.partition", "orders/0");
        MessageRef named = new MessageRef(partition, Shard.partition(PartitionId.of("0")), "3");

        var grouped = RecordCopier.group(Set.of(named, ref(0, 4)), partition, "orders", Optional.of(0));

        assertThat(grouped.get(0)).containsExactly(3L, 4L);
    }

    @Test
    void aTopicSourceRefusesReferencesNamingAPartitionResource() {
        ResourceId partition = ResourceId.of("kafka.partition", "orders/0");
        MessageRef named = new MessageRef(partition, Shard.partition(PartitionId.of("0")), "3");

        assertThatThrownBy(() -> RecordCopier.group(Set.of(named), SOURCE, "orders", Optional.empty()))
                .isInstanceOf(BrokerException.class);
    }

    @Test
    void whatWasNotAcknowledgedIsReportedWhenACopyStopsPartway() {
        Set<MessageRef> requested = Set.of(ref(0, 1), ref(0, 2), ref(1, 7));
        MessageRef written =
                new MessageRef(ResourceId.of("kafka.topic", "other"), Shard.partition(PartitionId.of("0")), "1");

        assertThat(RecordCopier.notAcknowledged(requested, List.of(written)))
                .containsExactlyInAnyOrder(ref(0, 2), ref(1, 7));
        assertThat(RecordCopier.notAcknowledged(requested, List.of())).hasSize(3);
    }

    @Test
    void aTargetPartitionOutsideTheTopicIsRefused() {
        List<TopicPartition> partitions = List.of(new TopicPartition("t", 0), new TopicPartition("t", 1));

        RecordCopier.requirePartition("t", Optional.empty(), partitions);
        RecordCopier.requirePartition("t", Optional.of(1), partitions);
        assertThatThrownBy(() -> RecordCopier.requirePartition("t", Optional.of(2), partitions))
                .isInstanceOfSatisfying(
                        BrokerException.class, e -> assertThat(e.status()).isEqualTo(Status.INVALID_ARGUMENT));
    }

    @Test
    void aCancelledWaitLeavesTheRestInDoubtAndKeepsTheInterrupt() {
        Runnable written = () -> {};
        Runnable cancelled = () -> {
            throw Deadlines.cancelled(null, new InterruptedException());
        };
        Runnable never = () -> {
            throw new AssertionError("not waited for after a cancellation");
        };
        try {
            RecordCopier.Settled settled = RecordCopier.settle(List.of(
                    new RecordCopier.Pending(ref(0, 1), written),
                    new RecordCopier.Pending(ref(0, 2), cancelled),
                    new RecordCopier.Pending(ref(0, 3), never)));

            assertThat(settled.acknowledged()).containsExactly(ref(0, 1));
            assertThat(settled.notDone()).containsExactly(ref(0, 2), ref(0, 3));
            assertThat(settled.inDoubt()).isTrue();
            assertThat(settled.failure()).isEmpty();
            assertThat(Thread.currentThread().isInterrupted()).isTrue();
        } finally {
            Thread.interrupted();
        }
    }
}
