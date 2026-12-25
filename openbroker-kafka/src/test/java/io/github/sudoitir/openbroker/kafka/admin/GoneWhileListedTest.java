package io.github.sudoitir.openbroker.kafka.admin;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyCollection;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import io.github.sudoitir.openbroker.BrokerException;
import io.github.sudoitir.openbroker.Deadline;
import io.github.sudoitir.openbroker.NodeId;
import io.github.sudoitir.openbroker.Status;
import io.github.sudoitir.openbroker.model.Attributes;
import io.github.sudoitir.openbroker.model.Kind;
import io.github.sudoitir.openbroker.model.KindId;
import io.github.sudoitir.openbroker.model.Resource;
import io.github.sudoitir.openbroker.model.ResourceQuery;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.Config;
import org.apache.kafka.clients.admin.ConsumerGroupDescription;
import org.apache.kafka.clients.admin.DescribeConfigsOptions;
import org.apache.kafka.clients.admin.DescribeConfigsResult;
import org.apache.kafka.clients.admin.DescribeConsumerGroupsOptions;
import org.apache.kafka.clients.admin.DescribeConsumerGroupsResult;
import org.apache.kafka.clients.admin.DescribeTopicsOptions;
import org.apache.kafka.clients.admin.DescribeTopicsResult;
import org.apache.kafka.clients.admin.DescribeTransactionsOptions;
import org.apache.kafka.clients.admin.DescribeTransactionsResult;
import org.apache.kafka.clients.admin.GroupListing;
import org.apache.kafka.clients.admin.ListGroupsOptions;
import org.apache.kafka.clients.admin.ListGroupsResult;
import org.apache.kafka.clients.admin.ListOffsetsOptions;
import org.apache.kafka.clients.admin.ListOffsetsResult;
import org.apache.kafka.clients.admin.ListOffsetsResult.ListOffsetsResultInfo;
import org.apache.kafka.clients.admin.ListShareGroupOffsetsOptions;
import org.apache.kafka.clients.admin.ListShareGroupOffsetsResult;
import org.apache.kafka.clients.admin.SharePartitionOffsetInfo;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.admin.TransactionDescription;
import org.apache.kafka.clients.admin.TransactionState;
import org.apache.kafka.common.GroupState;
import org.apache.kafka.common.GroupType;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.TopicCollection;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.TopicPartitionInfo;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.errors.GroupIdNotFoundException;
import org.apache.kafka.common.errors.TransactionalIdNotFoundException;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;
import org.apache.kafka.common.internals.KafkaFutureImpl;
import org.junit.jupiter.api.Test;

/** What goes away between the listing and the reading of its details is left out, and fails nothing. */
class GoneWhileListedTest {

    private static final Instant NOW = Instant.parse("2026-12-25T12:00:00Z");
    private static final Node NODE = new Node(1, "one", 9092);
    private static final TopicPartition ORDERS = new TopicPartition("orders", 0);
    private static final TopicPartition NEW = new TopicPartition("new", 0);
    private static final TopicPartition GONE = new TopicPartition("gone", 0);

    private final Admin admin = mock(Admin.class);

    private static <T> KafkaFuture<T> done(T value) {
        return KafkaFuture.completedFuture(value);
    }

    private static <T> KafkaFuture<T> failed(Throwable error) {
        KafkaFutureImpl<T> future = new KafkaFutureImpl<>();
        future.completeExceptionally(error);
        return future;
    }

    private static Kind kind(KindId id) {
        return KafkaKinds.base().stream()
                .filter(k -> k.id().equals(id))
                .findFirst()
                .orElseThrow();
    }

    private Context context(Reads reads) {
        Clock clock = Clock.fixed(NOW, ZoneOffset.UTC);
        Await await = new Await(Deadline.after(Duration.ofSeconds(5), clock), clock, NodeId.of("cluster"));
        return new Context(null, null, admin, await, NOW, reads);
    }

    private static TopicDescription topic(String name) {
        return new TopicDescription(
                name,
                false,
                List.of(new TopicPartitionInfo(0, NODE, List.of(NODE), List.of(NODE))),
                Set.of(),
                Uuid.randomUuid());
    }

    private void topics(String... names) {
        Map<String, KafkaFuture<TopicDescription>> found = new HashMap<>();
        for (String name : names) {
            found.put(name, done(topic(name)));
        }
        DescribeTopicsResult described = mock(DescribeTopicsResult.class);
        when(described.topicNameValues()).thenReturn(found);
        when(admin.describeTopics(any(TopicCollection.class), any(DescribeTopicsOptions.class)))
                .thenReturn(described);
    }

    private static DescribeConfigsResult configs(Map<String, KafkaFuture<Config>> answers) {
        Map<ConfigResource, KafkaFuture<Config>> values = new HashMap<>();
        answers.forEach((name, config) -> values.put(new ConfigResource(ConfigResource.Type.TOPIC, name), config));
        DescribeConfigsResult result = mock(DescribeConfigsResult.class);
        when(result.values()).thenReturn(values);
        return result;
    }

    private static Candidate topicCandidate(String name) {
        return new Candidate(Topics.id(name), List.of(), Attributes.empty());
    }

    private void offsets() {
        when(admin.listOffsets(anyMap(), any(ListOffsetsOptions.class)))
                .thenReturn(new ListOffsetsResult(Map.of(
                        ORDERS,
                        done(new ListOffsetsResultInfo(7, -1, Optional.empty())),
                        GONE,
                        failed(new UnknownTopicOrPartitionException("gone")))));
    }

    @Test
    void aTopicDeletedBeforeItsSettingsAreReadIsLeftOut() {
        topics("orders", "gone");
        DescribeConfigsResult answers = configs(Map.of(
                "orders", done(new Config(List.of())), "gone", failed(new UnknownTopicOrPartitionException("gone"))));
        when(admin.describeConfigs(anyCollection(), any(DescribeConfigsOptions.class)))
                .thenReturn(answers);
        Topics topics = new Topics(kind(KafkaKinds.TOPIC));

        List<Resource> listed = topics.resources(
                context(null),
                List.of(topicCandidate("orders"), topicCandidate("gone")),
                new Listing(ResourceQuery.of(KafkaKinds.TOPIC)));

        assertThat(listed).extracting(Resource::id).containsExactly(Topics.id("orders"));
        assertThat(topics.find(context(null), Topics.id("gone"))).isEmpty();
    }

    /** The broker that is asked for the settings may not have heard of a new topic yet. */
    @Test
    void aTopicThatABrokerDoesNotKnowYetIsAskedForAgain() {
        topics("orders");
        DescribeConfigsResult early = configs(Map.of("orders", failed(new UnknownTopicOrPartitionException("early"))));
        DescribeConfigsResult known = configs(Map.of("orders", done(new Config(List.of()))));
        when(admin.describeConfigs(anyCollection(), any(DescribeConfigsOptions.class)))
                .thenReturn(early, known);

        List<Resource> listed = new Topics(kind(KafkaKinds.TOPIC))
                .resources(
                        context(null),
                        List.of(topicCandidate("orders")),
                        new Listing(ResourceQuery.of(KafkaKinds.TOPIC)));

        assertThat(listed).hasSize(1);
    }

    private void groups() {
        ConsumerGroupDescription orders = mock(ConsumerGroupDescription.class);
        when(orders.groupId()).thenReturn("orders");
        when(orders.type()).thenReturn(GroupType.CONSUMER);
        when(orders.groupState()).thenReturn(GroupState.EMPTY);
        when(orders.groupEpoch()).thenReturn(Optional.empty());
        when(orders.members()).thenReturn(List.of());
        when(orders.coordinator()).thenReturn(Node.noNode());
        when(orders.partitionAssignor()).thenReturn("");
        when(admin.describeConsumerGroups(anyCollection(), any(DescribeConsumerGroupsOptions.class)))
                .thenReturn(new DescribeConsumerGroupsResult(
                        Map.of("orders", done(orders), "gone", failed(new GroupIdNotFoundException("gone")))));
        ListGroupsResult listed = mock(ListGroupsResult.class);
        when(listed.all())
                .thenReturn(done(List.of(
                        new GroupListing("orders", Optional.of(GroupType.CONSUMER), "consumer", Optional.empty()),
                        new GroupListing("gone", Optional.of(GroupType.CONSUMER), "consumer", Optional.empty()),
                        new GroupListing("new-type", Optional.of(GroupType.UNKNOWN), "", Optional.empty()))));
        when(admin.listGroups(any(ListGroupsOptions.class))).thenReturn(listed);
    }

    @Test
    void aGroupDeletedBeforeItIsDescribedIsLeftOut() {
        groups();
        Groups groups = new Groups(kind(KafkaKinds.GROUP));
        Listing listing = new Listing(ResourceQuery.of(KafkaKinds.GROUP));

        List<Resource> listed = groups.resources(context(null), groups.candidates(context(null), listing), listing);

        // One of a type that cannot be described is still listed.
        assertThat(listed)
                .extracting(Resource::id)
                .containsExactly(GroupInfo.resourceId("new-type"), GroupInfo.resourceId("orders"));
        assertThat(groups.find(context(null), GroupInfo.resourceId("gone"))).isEmpty();
        assertThatThrownBy(() -> Groups.info(context(null), "gone")).isInstanceOf(BrokerException.class);
    }

    @Test
    void theOffsetsOfADeletedTopicAreMissingFromAListingAndFailAnythingElse() {
        offsets();
        List<TopicPartition> both = List.of(ORDERS, GONE);

        assertThat(Offsets.latest(context(new Reads()), both)).isEqualTo(Map.of(ORDERS, 7L));
        assertThat(Offsets.earliest(context(new Reads()), both)).isEqualTo(Map.of(ORDERS, 7L));
        assertThatThrownBy(() -> Offsets.latest(context(null), both))
                .isInstanceOfSatisfying(
                        BrokerException.class, e -> assertThat(e.status()).isEqualTo(Status.NOT_FOUND));
    }

    /** The broker that is asked for the offsets may not have heard of a new topic yet, and then answers at once. */
    @Test
    void anOffsetThatABrokerDoesNotKnowYetIsAskedForAgain() {
        ListOffsetsResultInfo at = new ListOffsetsResultInfo(7, -1, Optional.empty());
        when(admin.listOffsets(anyMap(), any(ListOffsetsOptions.class)))
                .thenReturn(
                        new ListOffsetsResult(
                                Map.of(ORDERS, done(at), NEW, failed(new UnknownTopicOrPartitionException("early")))),
                        new ListOffsetsResult(Map.of(NEW, done(at))));

        assertThat(Offsets.latest(context(new Reads()), List.of(ORDERS, NEW))).isEqualTo(Map.of(ORDERS, 7L, NEW, 7L));
    }

    /** The partitions come from a description that is kept for a while, so this is not a matter of an instant. */
    @Test
    void thePartitionsOfADeletedTopicAreLeftOut() {
        offsets();
        Topology topology = mock(Topology.class);
        when(topology.read(any(), any()))
                .thenReturn(new Topology.Snapshot(NOW, List.of(topic("gone"), topic("orders")), 2));
        KafkaCluster cluster = mock(KafkaCluster.class);
        when(cluster.features(any(), any())).thenReturn(mock(ClusterFeatures.class));
        Context context = new Context(cluster, topology, admin, context(null).await(), NOW, new Reads());
        Partitions partitions = new Partitions(kind(KafkaKinds.PARTITION));
        Listing listing =
                new Listing(ResourceQuery.of(KafkaKinds.PARTITION).project(Set.of(KafkaKinds.LOG_END_OFFSET)));

        List<Resource> listed = partitions.resources(context, partitions.candidates(context, listing), listing);

        assertThat(listed).singleElement().satisfies(r -> {
            assertThat(r.id().path().segments()).contains("orders");
            assertThat(r.attributes().raw(KafkaKinds.LOG_END_OFFSET)).contains(7L);
        });
    }

    @Test
    void aTransactionalIdThatExpiredIsLeftOut() {
        TransactionDescription open =
                new TransactionDescription(1, TransactionState.EMPTY, 5, 0, 60_000, OptionalLong.empty(), Set.of());
        DescribeTransactionsResult result = mock(DescribeTransactionsResult.class);
        when(result.description("orders")).thenReturn(done(open));
        when(result.description("gone")).thenReturn(failed(new TransactionalIdNotFoundException("gone")));
        when(result.all()).thenReturn(failed(new TransactionalIdNotFoundException("gone")));
        when(admin.describeTransactions(anyCollection(), any(DescribeTransactionsOptions.class)))
                .thenReturn(result);

        List<Resource> listed = new TransactionalIds(kind(KafkaKinds.TRANSACTIONAL_ID))
                .resources(
                        context(null),
                        List.of(
                                new Candidate(TransactionalIds.id("orders"), List.of(), Attributes.empty()),
                                new Candidate(TransactionalIds.id("gone"), List.of(), Attributes.empty())),
                        new Listing(ResourceQuery.of(KafkaKinds.TRANSACTIONAL_ID)));

        assertThat(listed).extracting(Resource::id).containsExactly(TransactionalIds.id("orders"));
    }

    @Test
    void aShareGroupThatIsGoneStandsNowhere() {
        ListShareGroupOffsetsResult result = mock(ListShareGroupOffsetsResult.class);
        KafkaFuture<Map<TopicPartition, SharePartitionOffsetInfo>> at =
                done(Map.of(ORDERS, new SharePartitionOffsetInfo(3, Optional.empty(), Optional.empty())));
        when(result.partitionsToOffsetInfo("orders")).thenReturn(at);
        when(result.partitionsToOffsetInfo("gone")).thenReturn(failed(new GroupIdNotFoundException("gone")));
        when(result.all()).thenReturn(failed(new GroupIdNotFoundException("gone")));
        when(admin.listShareGroupOffsets(anyMap(), any(ListShareGroupOffsetsOptions.class)))
                .thenReturn(result);
        ShareSubscriptions subscriptions = new ShareSubscriptions(kind(KafkaKinds.GROUP_TOPIC));

        assertThat(subscriptions.ask(context(null), List.of("orders", "gone")))
                .containsOnlyKeys("orders", "gone")
                .hasEntrySatisfying("gone", offsets -> assertThat(offsets).isEmpty())
                .hasEntrySatisfying("orders", offsets -> assertThat(offsets).containsKey(ORDERS));
    }
}
