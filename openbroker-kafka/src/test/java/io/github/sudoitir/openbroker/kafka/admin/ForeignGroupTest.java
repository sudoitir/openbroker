package io.github.sudoitir.openbroker.kafka.admin;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyCollection;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.github.sudoitir.openbroker.BrokerException;
import io.github.sudoitir.openbroker.Deadline;
import io.github.sudoitir.openbroker.ErrorReasons;
import io.github.sudoitir.openbroker.NodeId;
import io.github.sudoitir.openbroker.Status;
import io.github.sudoitir.openbroker.messaging.Position;
import io.github.sudoitir.openbroker.model.Kind;
import io.github.sudoitir.openbroker.model.ResourceId;
import io.github.sudoitir.openbroker.model.Scope;
import io.github.sudoitir.openbroker.operation.Operation;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Optional;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.DeleteConsumerGroupsOptions;
import org.apache.kafka.clients.admin.DeleteConsumerGroupsResult;
import org.apache.kafka.clients.admin.GroupListing;
import org.apache.kafka.clients.admin.ListGroupsOptions;
import org.apache.kafka.clients.admin.ListGroupsResult;
import org.apache.kafka.common.GroupState;
import org.apache.kafka.common.GroupType;
import org.apache.kafka.common.KafkaFuture;
import org.junit.jupiter.api.Test;

/** A group of another protocol type (a Kafka Connect worker's) is listed, read and deleted, never read as consumers. */
class ForeignGroupTest {

    private static final Instant NOW = Instant.parse("2026-11-18T12:00:00Z");
    private static final ResourceId CONNECT = GroupInfo.resourceId("qa-connect");

    private static Context context(Admin admin) {
        Clock clock = Clock.fixed(NOW, ZoneOffset.UTC);
        Await await = new Await(Deadline.after(Duration.ofSeconds(5), clock), clock, NodeId.of("cluster"));
        return new Context(null, null, admin, await, NOW, null);
    }

    private static Admin admin(GroupState state) {
        Admin admin = mock(Admin.class);
        ListGroupsResult listed = mock(ListGroupsResult.class);
        when(listed.all())
                .thenReturn(KafkaFuture.completedFuture(List.of(new GroupListing(
                        "qa-connect", Optional.of(GroupType.CLASSIC), "connect", Optional.of(state)))));
        when(admin.listGroups(any(ListGroupsOptions.class))).thenReturn(listed);
        return admin;
    }

    private static Kind kind(String id) {
        return KafkaKinds.base().stream()
                .filter(k -> k.id().value().equals(id))
                .findFirst()
                .orElseThrow();
    }

    @Test
    void aGetReturnsTheGroupWithItsProtocolAndNoMembers() {
        Groups groups = new Groups(kind("kafka.group"));

        var resource = groups.find(context(admin(GroupState.STABLE)), CONNECT).orElseThrow();

        assertThat(resource.attributes().raw(KafkaKinds.GROUP_TYPE)).contains("classic");
        assertThat(resource.attributes().raw(KafkaKinds.GROUP_STATE)).contains("stable");
        assertThat(resource.attributes().raw(KafkaKinds.PROTOCOL_TYPE)).contains("connect");
        assertThat(resource.attributes().raw(KafkaKinds.MEMBERS)).isEmpty();
        assertThat(resource.attributes()
                        .raw(KafkaKinds.READ_ONLY_REASON)
                        .orElseThrow()
                        .toString())
                .contains("'connect' protocol");
    }

    @Test
    void anEmptyGroupDeletePreviewsAndDeletes() {
        Admin admin = admin(GroupState.EMPTY);
        DeleteConsumerGroupsResult deleted = mock(DeleteConsumerGroupsResult.class);
        when(deleted.all()).thenReturn(KafkaFuture.completedFuture(null));
        when(admin.deleteConsumerGroups(anyCollection(), any(DeleteConsumerGroupsOptions.class)))
                .thenReturn(deleted);
        Groups groups = new Groups(kind("kafka.group"));
        Context context = context(admin);

        assertThat(groups.preview(context, CONNECT, Operation.delete(), Scope.whole())
                        .estimate()
                        .count())
                .isNotNull();
        groups.execute(context, CONNECT, Operation.delete(), Scope.whole());

        verify(admin).deleteConsumerGroups(anyCollection(), any(DeleteConsumerGroupsOptions.class));
    }

    @Test
    void aGroupThatIsNotEmptyIsNotDeleted() {
        Admin admin = admin(GroupState.STABLE);
        Groups groups = new Groups(kind("kafka.group"));

        assertThatThrownBy(() -> groups.preview(context(admin), CONNECT, Operation.delete(), Scope.whole()))
                .isInstanceOfSatisfying(BrokerException.class, e -> {
                    assertThat(e.status()).isEqualTo(Status.FAILED_PRECONDITION);
                    assertThat(e.reason()).isEqualTo(ErrorReasons.HAS_CONSUMERS);
                    assertThat(e.getMessage()).contains("'connect' protocol");
                });
        verify(admin, never()).deleteConsumerGroups(anyCollection(), any(DeleteConsumerGroupsOptions.class));
    }

    @Test
    void anOffsetResetNamesTheProtocolInsteadOfSayingTheGroupIsGone() {
        Admin admin = admin(GroupState.EMPTY);
        ConsumerSubscriptions subscriptions = new ConsumerSubscriptions(kind("kafka.group-topic"));
        ResourceId subscription = ResourceId.of("kafka.group-topic", "qa-connect", "orders");

        assertThatThrownBy(() -> subscriptions.execute(
                        context(admin), subscription, new Operation.Seek(Position.earliest()), Scope.whole()))
                .isInstanceOfSatisfying(BrokerException.class, e -> {
                    assertThat(e.status()).isEqualTo(Status.FAILED_PRECONDITION);
                    assertThat(e.getMessage()).contains("'connect' protocol");
                });
    }
}
