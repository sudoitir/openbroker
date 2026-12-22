package io.github.sudoitir.openbroker.kafka.admin;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.sudoitir.openbroker.BrokerException;
import io.github.sudoitir.openbroker.ErrorReasons;
import io.github.sudoitir.openbroker.Status;
import io.github.sudoitir.openbroker.model.Attributes;
import io.github.sudoitir.openbroker.model.MetricKeys;
import io.github.sudoitir.openbroker.model.ResourceId;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.OptionalInt;
import java.util.OptionalLong;
import java.util.Set;
import org.apache.kafka.common.GroupState;
import org.apache.kafka.common.GroupType;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;

class SubscriptionsTest {

    private static final ResourceId ID = ResourceId.of("kafka.group-topic", "g", "t");

    private static GroupInfo group(GroupState state, List<GroupInfo.Member> members) {
        return new GroupInfo(
                "g", GroupType.CLASSIC, state, OptionalInt.empty(), members, OptionalInt.empty(), "", Set.of());
    }

    @Test
    void anEmptySettledGroupMayBeMoved() {
        assertThatCode(() -> Subscriptions.requireIdle(ID, group(GroupState.EMPTY, List.of()), "move"))
                .doesNotThrowAnyException();
    }

    @Test
    void aGroupWithMembersIsRefusedNamingThem() {
        GroupInfo busy = group(GroupState.STABLE, List.of(new GroupInfo.Member("m-1", "app", "10.0.0.1", Set.of())));

        assertThatThrownBy(() -> Subscriptions.requireIdle(ID, busy, "move the offsets of"))
                .isInstanceOfSatisfying(BrokerException.class, e -> {
                    assertThat(e.status()).isEqualTo(Status.FAILED_PRECONDITION);
                    assertThat(e.reason()).isEqualTo(ErrorReasons.NOT_EMPTY);
                    assertThat(e.getMessage()).contains("has active members").contains("app@10.0.0.1");
                });
    }

    @Test
    void aGroupThatIsRebalancingIsRefusedEvenWithoutMembers() {
        assertThatThrownBy(
                        () -> Subscriptions.requireIdle(ID, group(GroupState.PREPARING_REBALANCE, List.of()), "move"))
                .isInstanceOfSatisfying(BrokerException.class, e -> {
                    assertThat(e.status()).isEqualTo(Status.FAILED_PRECONDITION);
                    assertThat(e.reason()).isEqualTo(ErrorReasons.NOT_EMPTY);
                    assertThat(e.getMessage()).contains("is rebalancing").contains("Try again once it settles");
                });
    }

    @Test
    void onlyTheMembersThatReadTheTopicAreItsConsumers() {
        List<GroupInfo.Member> members = List.of(
                new GroupInfo.Member("m-1", "app", "10.0.0.1", Set.of("t")),
                new GroupInfo.Member("m-2", "app", "10.0.0.2", Set.of("other")),
                new GroupInfo.Member("m-3", "app", "10.0.0.3", Set.of()));

        assertThat(Subscriptions.readers(group(GroupState.STABLE, members), "t"))
                .isEqualTo(1);
        assertThat(Subscriptions.readers(group(GroupState.STABLE, members), "left"))
                .isZero();
        // Nobody holds a partition in a rebalance, and that is no reason to say that nobody reads.
        assertThat(Subscriptions.readers(group(GroupState.PREPARING_REBALANCE, members), "left"))
                .isEqualTo(3);
    }

    private static final TopicPartition FIRST = new TopicPartition("t", 0);
    private static final TopicPartition SECOND = new TopicPartition("t", 1);

    private static Attributes counted(
            Map<TopicPartition, Long> positions, Map<TopicPartition, Long> start, Map<TopicPartition, Long> end) {
        Map<TopicPartition, Subscriptions.Standing> at = new HashMap<>();
        positions.forEach((tp, offset) -> at.put(tp, new Subscriptions.Standing(offset, OptionalLong.empty())));
        Attributes.Builder out = Attributes.builder();
        Subscriptions.counted(List.of(FIRST, SECOND), at, start, end, out);
        return out.build();
    }

    @Test
    void theLogAndTheGroupAreCountedOverEveryPartition() {
        Attributes counted = counted(
                Map.of(FIRST, 40L, SECOND, 5L), Map.of(FIRST, 0L, SECOND, 0L), Map.of(FIRST, 100L, SECOND, 10L));

        assertThat(counted.get(MetricKeys.ENQUEUED).orElseThrow().asLong()).isEqualTo(110);
        assertThat(counted.get(MetricKeys.ACKNOWLEDGED).orElseThrow().asLong()).isEqualTo(45);
    }

    @Test
    void aPartitionWhoseEndIsUnknownLeavesNoCounterThatWouldJumpWhenItIsBack() {
        Attributes counted = counted(Map.of(FIRST, 40L, SECOND, 5L), Map.of(FIRST, 0L), Map.of(FIRST, 100L));

        assertThat(counted.asMap()).isEmpty();
    }

    @Test
    void aGroupWithoutAnOffsetSomewhereIsNotCountedUnlessThereIsNothingToRead() {
        Map<TopicPartition, Long> positions = Map.of(FIRST, 40L);
        Map<TopicPartition, Long> end = Map.of(FIRST, 100L, SECOND, 10L);

        Attributes unread = counted(positions, Map.of(FIRST, 0L, SECOND, 0L), end);
        assertThat(unread.get(MetricKeys.ENQUEUED).orElseThrow().asLong()).isEqualTo(110);
        assertThat(unread.get(MetricKeys.ACKNOWLEDGED)).isEmpty();

        Attributes empty = counted(positions, Map.of(FIRST, 0L, SECOND, 10L), end);
        assertThat(empty.get(MetricKeys.ACKNOWLEDGED).orElseThrow().asLong()).isEqualTo(50);
    }
}
