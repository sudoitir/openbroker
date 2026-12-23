package io.github.sudoitir.openbroker.kafka.admin;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import io.github.sudoitir.openbroker.ClusterSpec;
import io.github.sudoitir.openbroker.ConnectOptions;
import io.github.sudoitir.openbroker.CredentialSource;
import io.github.sudoitir.openbroker.Deadline;
import io.github.sudoitir.openbroker.Endpoint;
import io.github.sudoitir.openbroker.NodeId;
import io.github.sudoitir.openbroker.Plane;
import io.github.sudoitir.openbroker.kafka.KafkaOptions;
import io.github.sudoitir.openbroker.spi.DriverContext;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Supplier;
import java.util.stream.IntStream;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.ListOffsetsOptions;
import org.apache.kafka.clients.admin.ListOffsetsResult;
import org.apache.kafka.clients.admin.ListOffsetsResult.ListOffsetsResultInfo;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.TopicPartitionInfo;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.internals.KafkaFutureImpl;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

/** The ends of topics: one partition that cannot answer takes nothing from the others. */
class LogEndsTest {

    private static final Instant NOW = Instant.parse("2026-12-23T12:00:00Z");
    private static final Node NODE = new Node(1, "one", 9092);

    private final Admin admin = mock(Admin.class);

    private static TopicDescription topic(String name, Node... leaders) {
        return new TopicDescription(
                name,
                false,
                IntStream.range(0, leaders.length)
                        .mapToObj(i -> new TopicPartitionInfo(i, leaders[i], List.of(NODE), List.of(NODE)))
                        .toList());
    }

    @Test
    @SuppressWarnings("unchecked")
    void aPartitionWithoutALeaderIsNotAskedAndOneThatFailsIsUnanswered() {
        KafkaFutureImpl<ListOffsetsResultInfo> failed = new KafkaFutureImpl<>();
        failed.completeExceptionally(new TimeoutException("no answer"));
        when(admin.listOffsets(anyMap(), any(ListOffsetsOptions.class)))
                .thenReturn(new ListOffsetsResult(Map.of(
                        new TopicPartition("orders", 0),
                        KafkaFuture.completedFuture(new ListOffsetsResultInfo(7, -1, Optional.empty())),
                        new TopicPartition("orders", 2),
                        failed)));

        Map<String, List<Long>> ends =
                Offsets.ends(context(), List.of(topic("orders", NODE, null, NODE), topic("lost", Node.noNode())));

        assertThat(ends).isEqualTo(Map.of("orders", List.of(7L, -1L, -1L), "lost", List.of(-1L)));
        ArgumentCaptor<Map<TopicPartition, OffsetSpec>> asked = ArgumentCaptor.forClass(Map.class);
        verify(admin).listOffsets(asked.capture(), any(ListOffsetsOptions.class));
        assertThat(asked.getValue().keySet())
                .isEqualTo(Set.of(new TopicPartition("orders", 0), new TopicPartition("orders", 2)));
    }

    @Test
    void aPartitionWithAReplicaOutOfSyncIsUnanswered() {
        TopicDescription behind = new TopicDescription(
                "behind",
                false,
                List.of(new TopicPartitionInfo(0, NODE, List.of(NODE, new Node(2, "two", 9092)), List.of(NODE))));

        assertThat(Offsets.ends(context(), List.of(behind))).isEqualTo(Map.of("behind", List.of(-1L)));
        verifyNoInteractions(admin);
    }

    @Test
    void nothingIsAskedWhenNoPartitionHasALeader() {
        assertThat(Offsets.ends(context(), List.of(topic("lost", Node.noNode()))))
                .isEqualTo(Map.of("lost", List.of(-1L)));
        verifyNoInteractions(admin);
    }

    private Context context() {
        return new Context(cluster(), null, admin, await(), NOW, null);
    }

    private static Await await() {
        Clock clock = Clock.fixed(NOW, ZoneOffset.UTC);
        return new Await(Deadline.after(Duration.ofSeconds(5), clock), clock, NodeId.of("cluster"));
    }

    private static KafkaCluster cluster() {
        ClusterSpec spec = new ClusterSpec(
                List.of(), List.of(Endpoint.of(Plane.DATA, KafkaOptions.PROTOCOL, "127.0.0.1:1")), Map.of());
        DriverContext context = new DriverContext() {
            @Override
            public ConnectOptions options() {
                return ConnectOptions.defaults();
            }

            @Override
            public <T extends AutoCloseable> T shared(String key, Class<T> type, Supplier<T> factory) {
                return factory.get();
            }

            @Override
            public void evict(String key) {
                // This test does not keep a shared client, so there is nothing to drop.
            }
        };
        return new KafkaCluster(spec, CredentialSource.none(), context);
    }
}
