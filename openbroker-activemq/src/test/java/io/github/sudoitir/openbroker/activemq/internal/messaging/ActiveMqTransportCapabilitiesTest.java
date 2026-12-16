package io.github.sudoitir.openbroker.activemq.internal.messaging;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.sudoitir.openbroker.activemq.ActiveMqKinds;
import io.github.sudoitir.openbroker.messaging.DeduplicationScope;
import io.github.sudoitir.openbroker.messaging.Guarantee;
import io.github.sudoitir.openbroker.messaging.OrderingScope;
import io.github.sudoitir.openbroker.messaging.PrefetchBound;
import io.github.sudoitir.openbroker.messaging.SettlementScope;
import io.github.sudoitir.openbroker.messaging.SubscriptionCapabilities;
import io.github.sudoitir.openbroker.messaging.SystemRetry;
import io.github.sudoitir.openbroker.messaging.TransportCapabilities;
import org.junit.jupiter.api.Test;

/** What the transport declares, which the TCK trusts: each line is a promise the driver keeps. */
class ActiveMqTransportCapabilitiesTest {

    private static final TransportCapabilities CAPABILITIES = ActiveMqTransport.CAPABILITIES;

    @Test
    void itDeclaresTheThreeGuarantees() {
        assertThat(CAPABILITIES.guarantees())
                .containsExactlyInAnyOrder(Guarantee.AT_MOST_ONCE, Guarantee.AT_LEAST_ONCE, Guarantee.TRANSACTED);
    }

    /** The broker drops a duplicate by producer id only across the client's own failover, which the driver avoids. */
    @Test
    void itDeduplicatesNothingSoOrderedAtLeastOnceSendingIsNotOffered() {
        assertThat(CAPABILITIES.deduplication()).isEqualTo(DeduplicationScope.NONE);
        assertThat(CAPABILITIES.deduplication().satisfies(DeduplicationScope.SESSION))
                .isFalse();
    }

    @Test
    void itBoundsPrefetchInMessagesAndFollowsAFailover() {
        assertThat(CAPABILITIES.prefetchBounds()).containsExactly(PrefetchBound.MESSAGES);
        assertThat(CAPABILITIES.failover()).isTrue();
    }

    @Test
    void theQueueIsTheOnlySubscriptionAndKeepsGroupAndSubscriptionOrder() {
        assertThat(CAPABILITIES.subscriptions()).containsOnlyKeys(ActiveMqKinds.QUEUE);
        SubscriptionCapabilities queue = CAPABILITIES.subscription(ActiveMqKinds.QUEUE);
        assertThat(queue.orderings())
                .containsExactlyInAnyOrder(OrderingScope.NONE, OrderingScope.GROUP, OrderingScope.SUBSCRIPTION);
        assertThat(CAPABILITIES.orderings()).containsAll(queue.orderings());
    }

    @Test
    void aReleaseSettlesOnTheReceiverAndSenderJoinsItsTransaction() {
        SubscriptionCapabilities queue = CAPABILITIES.subscription(ActiveMqKinds.QUEUE);
        assertThat(queue.pullSettlement()).isEqualTo(SettlementScope.RECEIVER);
        assertThat(queue.joinedTransactions()).isTrue();
    }

    /** The broker counts nothing of its own accord, so the client's retry is the only one. */
    @Test
    void theSystemEnforcesNoRetry() {
        assertThat(CAPABILITIES.subscription(ActiveMqKinds.QUEUE).retry()).isEqualTo(SystemRetry.NONE);
    }

    /** A consumer that closes hands its unacknowledged messages back with the redelivery counter raised. */
    @Test
    void anUncountedReleaseStillCountsADelivery() {
        assertThat(CAPABILITIES.subscription(ActiveMqKinds.QUEUE).releaseCountsDelivery())
                .isTrue();
    }
}
