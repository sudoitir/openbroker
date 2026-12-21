package io.github.sudoitir.openbroker.kafka.admin;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import io.github.sudoitir.openbroker.BrokerException;
import io.github.sudoitir.openbroker.ConnectOptions;
import io.github.sudoitir.openbroker.Deadline;
import io.github.sudoitir.openbroker.NodeId;
import io.github.sudoitir.openbroker.Status;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Function;
import java.util.stream.IntStream;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.GroupListing;
import org.apache.kafka.clients.admin.ListConsumerGroupOffsetsOptions;
import org.apache.kafka.clients.admin.ListConsumerGroupOffsetsResult;
import org.apache.kafka.clients.admin.ListConsumerGroupOffsetsSpec;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.GroupState;
import org.apache.kafka.common.GroupType;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.GroupAuthorizationException;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.internals.KafkaFutureImpl;
import org.junit.jupiter.api.Test;

/** Groups are asked in the way their cluster answers fastest, and the ones that do not answer in time are counted. */
class GroupOffsetsTest {

    private static final TopicPartition ORDERS = new TopicPartition("orders", 0);

    private final List<Integer> asked = new ArrayList<>();

    /** A cluster whose brokers take many groups in one request or not, and answer for each group as told. */
    private Context context(
            boolean batched, Duration left, Function<String, KafkaFuture<Map<TopicPartition, OffsetAndMetadata>>> of) {
        Admin admin = mock(Admin.class);
        when(admin.listConsumerGroupOffsets(anyMap(), any(ListConsumerGroupOffsetsOptions.class)))
                .thenAnswer(call -> {
                    Map<String, ListConsumerGroupOffsetsSpec> specs = call.getArgument(0);
                    asked.add(specs.size());
                    ListConsumerGroupOffsetsResult result = mock(ListConsumerGroupOffsetsResult.class);
                    when(result.partitionsToOffsetAndMetadata(anyString()))
                            .thenAnswer(group -> of.apply(group.getArgument(0)));
                    return result;
                });
        Clock clock = Clock.systemUTC();
        int offsetFetch = batched ? 8 : 5;
        int findCoordinator = batched ? 4 : 2;
        KafkaCluster cluster = mock(KafkaCluster.class);
        when(cluster.options()).thenReturn(ConnectOptions.defaults());
        when(cluster.apis(any(), any(), any()))
                .thenReturn(ClusterApis.of(
                        List.of(new ApiVersions.Keys(Map.of((short) 9, offsetFetch, (short) 10, findCoordinator))),
                        1,
                        false));
        Await await = new Await(Deadline.after(left, clock), clock, NodeId.of("cluster"));
        return new Context(cluster, null, admin, await, clock.instant(), null);
    }

    private static KafkaFuture<Map<TopicPartition, OffsetAndMetadata>> at(Long offset) {
        Map<TopicPartition, OffsetAndMetadata> offsets = new HashMap<>();
        offsets.put(ORDERS, offset == null ? null : new OffsetAndMetadata(offset));
        return KafkaFuture.completedFuture(offsets);
    }

    private static <T> KafkaFuture<T> failed(RuntimeException error) {
        KafkaFutureImpl<T> future = new KafkaFutureImpl<>();
        future.completeExceptionally(error);
        return future;
    }

    private static List<GroupListing> groups(int count) {
        return IntStream.range(0, count)
                .mapToObj(i -> listing("g" + i, Optional.empty()))
                .toList();
    }

    private static GroupListing listing(String id, Optional<GroupType> type) {
        return new GroupListing(id, type, "consumer", Optional.of(GroupState.EMPTY));
    }

    @Test
    void anOlderClusterIsAskedForEachGroupByItself() {
        Context context = context(false, Duration.ofSeconds(10), group -> at(group.equals("g7") ? null : 3L));

        GroupOffsets.Standings found = GroupOffsets.on(context, groups(450), List.of(ORDERS));

        assertThat(asked).hasSize(450).containsOnly(1);
        assertThat(found.unread()).isZero();
        // A group without a commit on the partition stands nowhere on it.
        assertThat(found.offsets()).hasSize(449).doesNotContainKey("g7").containsEntry("g8", Map.of(ORDERS, 3L));
    }

    @Test
    void aClusterThatTakesManyGroupsInOneRequestIsAskedOnce() {
        Context context = context(true, Duration.ofSeconds(10), group -> at(3L));

        assertThat(GroupOffsets.on(context, groups(450), List.of(ORDERS)).offsets())
                .hasSize(450);
        assertThat(asked).containsExactly(450);
    }

    @Test
    void groupsThatDoNotAnswerInTimeAreCountedAndLeaveTimeForTheRest() {
        Context context =
                context(false, Duration.ofSeconds(2), group -> group.equals("g0") ? at(3L) : new KafkaFutureImpl<>());

        GroupOffsets.Standings found = GroupOffsets.on(context, groups(1_000), List.of(ORDERS));

        assertThat(found.offsets()).containsOnlyKeys("g0");
        assertThat(found.unread()).isEqualTo(999);
        assertThat(found.note("hold offsets"))
                .startsWith("999 groups could not be read")
                .contains("may hold offsets");
        assertThat(asked).as("no window is asked once the time is out").hasSize(GroupOffsets.WINDOW);
        assertThat(context.await().expired()).isFalse();
    }

    @Test
    void aGroupTheClientGaveUpOnAndOneOfAnUnknownTypeAreCounted() {
        Context context = context(
                true,
                Duration.ofSeconds(10),
                group -> group.equals("g0") ? failed(new TimeoutException("late")) : at(1L));
        List<GroupListing> groups = new ArrayList<>(groups(2));
        groups.add(listing("new", Optional.of(GroupType.UNKNOWN)));

        GroupOffsets.Standings found = GroupOffsets.on(context, groups, List.of(ORDERS));

        assertThat(found.offsets()).containsOnlyKeys("g1");
        assertThat(found.unread()).isEqualTo(2);
    }

    @Test
    void aRefusalIsNotAGroupThatWasLate() {
        Context context = context(true, Duration.ofSeconds(10), group -> failed(new GroupAuthorizationException("no")));

        assertThatThrownBy(() -> GroupOffsets.on(context, groups(2), List.of(ORDERS)))
                .isInstanceOfSatisfying(
                        BrokerException.class, e -> assertThat(e.status()).isEqualTo(Status.PERMISSION_DENIED));
    }

    @Test
    void aReadThatNeedsEveryGroupFailsWhenOneIsLate() {
        Context context = context(false, Duration.ofMillis(200), group -> new KafkaFutureImpl<>());
        Map<String, ListConsumerGroupOffsetsSpec> specs =
                Map.of("a", new ListConsumerGroupOffsetsSpec(), "b", new ListConsumerGroupOffsetsSpec());

        assertThatThrownBy(() -> GroupOffsets.consumers(context, specs))
                .isInstanceOfSatisfying(
                        BrokerException.class, e -> assertThat(e.status()).isEqualTo(Status.DEADLINE_EXCEEDED));
    }
}
