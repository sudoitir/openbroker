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
import io.github.sudoitir.openbroker.model.Attributes;
import io.github.sudoitir.openbroker.model.Resource;
import io.github.sudoitir.openbroker.model.ResourceQuery;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.DescribeConfigsOptions;
import org.apache.kafka.clients.admin.DescribeConfigsResult;
import org.apache.kafka.clients.admin.DescribeTopicsOptions;
import org.apache.kafka.clients.admin.DescribeTopicsResult;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.TopicCollection;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.errors.TopicAuthorizationException;
import org.junit.jupiter.api.Test;

/** An account that may describe a topic but not read its settings still lists the topic. */
class TopicConfigsTest {

    private static final Instant NOW = Instant.parse("2026-11-18T12:00:00Z");

    private static Context context(Admin admin) {
        Clock clock = Clock.fixed(NOW, ZoneOffset.UTC);
        Await await = new Await(Deadline.after(Duration.ofSeconds(5), clock), clock, NodeId.of("cluster"));
        return new Context(null, null, admin, await, NOW, null);
    }

    private static Admin admin() {
        Admin admin = mock(Admin.class);
        TopicDescription orders = new TopicDescription("orders", false, List.of(), Set.of(), Uuid.randomUuid());
        DescribeTopicsResult described = mock(DescribeTopicsResult.class);
        when(described.topicNameValues()).thenReturn(Map.of("orders", KafkaFuture.completedFuture(orders)));
        when(admin.describeTopics(any(TopicCollection.class), any(DescribeTopicsOptions.class)))
                .thenReturn(described);
        KafkaFuture<org.apache.kafka.clients.admin.Config> refused =
                new org.apache.kafka.common.internals.KafkaFutureImpl<>();
        ((org.apache.kafka.common.internals.KafkaFutureImpl<org.apache.kafka.clients.admin.Config>) refused)
                .completeExceptionally(new TopicAuthorizationException(Set.of("orders")));
        DescribeConfigsResult configs = mock(DescribeConfigsResult.class);
        when(configs.values()).thenReturn(Map.of(new ConfigResource(ConfigResource.Type.TOPIC, "orders"), refused));
        when(admin.describeConfigs(anyCollection(), any(DescribeConfigsOptions.class)))
                .thenReturn(configs);
        return admin;
    }

    private static Topics topics() {
        return new Topics(KafkaKinds.base().stream()
                .filter(k -> k.id().value().equals("kafka.topic"))
                .findFirst()
                .orElseThrow());
    }

    private static Candidate candidate() {
        return new Candidate(Topics.id("orders"), List.of(), Attributes.empty());
    }

    @Test
    void aTopicWhoseSettingsAreRefusedIsListedWithTheMarker() {
        Admin admin = admin();

        List<Resource> listed = topics().resources(
                        context(admin), List.of(candidate()), new Listing(ResourceQuery.of(KafkaKinds.TOPIC)));

        assertThat(listed).singleElement().satisfies(topic -> {
            assertThat(topic.attributes().raw(KafkaKinds.CONFIGS_UNAVAILABLE)).isPresent();
            assertThat(topic.attributes().raw(KafkaKinds.CONFIGS_PERMISSION))
                    .contains("Describe configs on the topic resource");
            assertThat(topic.attributes().raw(KafkaKinds.PARTITIONS)).isPresent();
        });
    }

    @Test
    void aProjectionWithoutSettingsNeverAsksForThem() {
        Admin admin = admin();
        Listing listing = new Listing(ResourceQuery.of(KafkaKinds.TOPIC).project(Set.of(KafkaKinds.PARTITIONS)));

        List<Resource> listed = topics().resources(context(admin), List.of(candidate()), listing);

        assertThat(listed).hasSize(1);
        verify(admin, never()).describeConfigs(anyCollection(), any(DescribeConfigsOptions.class));
    }
}
