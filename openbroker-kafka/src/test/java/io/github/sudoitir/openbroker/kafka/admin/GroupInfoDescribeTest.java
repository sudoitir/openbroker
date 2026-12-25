package io.github.sudoitir.openbroker.kafka.admin;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyCollection;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.github.sudoitir.openbroker.Deadline;
import io.github.sudoitir.openbroker.NodeId;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.ConsumerGroupDescription;
import org.apache.kafka.clients.admin.DescribeConsumerGroupsOptions;
import org.apache.kafka.clients.admin.DescribeConsumerGroupsResult;
import org.apache.kafka.clients.admin.DescribeShareGroupsOptions;
import org.apache.kafka.clients.admin.DescribeShareGroupsResult;
import org.apache.kafka.clients.admin.GroupListing;
import org.apache.kafka.clients.admin.ShareGroupDescription;
import org.apache.kafka.common.GroupState;
import org.apache.kafka.common.GroupType;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.Node;
import org.junit.jupiter.api.Test;

class GroupInfoDescribeTest {

    private static final Instant NOW = Instant.parse("2026-11-18T12:00:00Z");

    @Test
    void aGroupOfAnotherSystemIsLeftUndescribedBesideConsumerAndShareGroups() {
        Admin admin = mock(Admin.class);
        ConsumerGroupDescription orders = mock(ConsumerGroupDescription.class);
        when(orders.groupId()).thenReturn("orders");
        when(orders.type()).thenReturn(GroupType.CLASSIC);
        when(orders.groupState()).thenReturn(GroupState.EMPTY);
        when(orders.groupEpoch()).thenReturn(Optional.empty());
        when(orders.members()).thenReturn(List.of());
        when(orders.coordinator()).thenReturn(Node.noNode());
        when(orders.partitionAssignor()).thenReturn("");
        DescribeConsumerGroupsResult consumers = mock(DescribeConsumerGroupsResult.class);
        when(consumers.describedGroups()).thenReturn(Map.of("orders", KafkaFuture.completedFuture(orders)));
        when(admin.describeConsumerGroups(anyCollection(), any(DescribeConsumerGroupsOptions.class)))
                .thenReturn(consumers);
        ShareGroupDescription shared = mock(ShareGroupDescription.class);
        when(shared.groupId()).thenReturn("shared");
        when(shared.groupState()).thenReturn(GroupState.EMPTY);
        when(shared.groupEpoch()).thenReturn(1);
        when(shared.members()).thenReturn(List.of());
        when(shared.coordinator()).thenReturn(Node.noNode());
        DescribeShareGroupsResult shares = mock(DescribeShareGroupsResult.class);
        when(shares.describedGroups()).thenReturn(Map.of("shared", KafkaFuture.completedFuture(shared)));
        when(admin.describeShareGroups(anyCollection(), any(DescribeShareGroupsOptions.class)))
                .thenReturn(shares);
        Clock clock = Clock.fixed(NOW, ZoneOffset.UTC);
        Await await = new Await(Deadline.after(Duration.ofSeconds(5), clock), clock, NodeId.of("cluster"));
        Context context = new Context(null, null, admin, await, NOW, null);

        Map<String, GroupInfo> described = GroupInfo.ask(
                context,
                List.of(
                        new GroupListing("orders", Optional.of(GroupType.CLASSIC), "consumer", Optional.empty()),
                        new GroupListing("idle", Optional.empty(), "", Optional.empty()),
                        new GroupListing("qa-connect", Optional.of(GroupType.CLASSIC), "connect", Optional.empty()),
                        new GroupListing("shared", Optional.of(GroupType.SHARE), "share", Optional.empty())));

        assertThat(described).containsOnlyKeys("orders", "shared", "qa-connect");
        assertThat(described.get("qa-connect").foreign()).isTrue();
        assertThat(described.get("qa-connect").members()).isEmpty();
        verify(admin)
                .describeConsumerGroups(
                        org.mockito.ArgumentMatchers.argThat(
                                ids -> List.copyOf(ids).equals(List.of("orders", "idle"))),
                        any(DescribeConsumerGroupsOptions.class));
        verify(admin, never())
                .describeConsumerGroups(
                        org.mockito.ArgumentMatchers.argThat(ids -> ids.contains("qa-connect")),
                        any(DescribeConsumerGroupsOptions.class));
    }
}
