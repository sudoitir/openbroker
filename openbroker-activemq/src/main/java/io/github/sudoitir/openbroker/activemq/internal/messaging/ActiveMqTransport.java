package io.github.sudoitir.openbroker.activemq.internal.messaging;

import io.github.sudoitir.openbroker.activemq.ActiveMqKinds;
import io.github.sudoitir.openbroker.activemq.internal.ClusterContext;
import io.github.sudoitir.openbroker.activemq.internal.NodeHandle;
import io.github.sudoitir.openbroker.activemq.internal.Selectors;
import io.github.sudoitir.openbroker.messaging.DeduplicationScope;
import io.github.sudoitir.openbroker.messaging.Guarantee;
import io.github.sudoitir.openbroker.messaging.LinkListener;
import io.github.sudoitir.openbroker.messaging.MessageHandler;
import io.github.sudoitir.openbroker.messaging.OperationInfo;
import io.github.sudoitir.openbroker.messaging.OperationType;
import io.github.sudoitir.openbroker.messaging.OrderingScope;
import io.github.sudoitir.openbroker.messaging.PrefetchBound;
import io.github.sudoitir.openbroker.messaging.Processor;
import io.github.sudoitir.openbroker.messaging.ProcessorOptions;
import io.github.sudoitir.openbroker.messaging.Receiver;
import io.github.sudoitir.openbroker.messaging.ReceiverOptions;
import io.github.sudoitir.openbroker.messaging.SendTarget;
import io.github.sudoitir.openbroker.messaging.Sender;
import io.github.sudoitir.openbroker.messaging.SenderOptions;
import io.github.sudoitir.openbroker.messaging.SettlementScope;
import io.github.sudoitir.openbroker.messaging.SubscriptionCapabilities;
import io.github.sudoitir.openbroker.messaging.SystemRetry;
import io.github.sudoitir.openbroker.messaging.Transport;
import io.github.sudoitir.openbroker.messaging.TransportCapabilities;
import io.github.sudoitir.openbroker.model.ResourceId;
import io.github.sudoitir.openbroker.model.Scope;
import io.github.sudoitir.openbroker.support.messaging.Declared;
import io.github.sudoitir.openbroker.support.messaging.ProcessorEngine;
import io.github.sudoitir.openbroker.support.messaging.Retries;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

/**
 * The messaging client over OpenWire connections the driver owns: one connection and session per link, so a link's
 * acknowledgements and transaction are its own. A link that is lost is reopened by the driver on the node that served
 * last and then the others of its store group, and its state changes reach {@link #watch}. A link scoped to a node
 * uses that node's group; a link on the whole cluster of a network uses the group that served last, and the others
 * when it cannot.
 *
 * <p>What it does on ActiveMQ Classic:
 *
 * <ul>
 *   <li>Retries. The broker counts no failed deliveries of its own accord, so the default resolves to {@code MANAGED}
 *       and a {@code SYSTEM} policy is refused. With {@code MANAGED} the client counts: an ordered processor retries
 *       in place, an unordered one releases the message with the backoff, which the receiver holds until it is due, and
 *       a message is dead-lettered to the policy's target after the last attempt. {@code Reject} dead-letters at once:
 *       to the policy's target, or by a poison acknowledgement to the broker's dead-letter strategy.
 *   <li>Deduplication is {@code NONE}: the broker suppresses duplicates by producer id only across the client's own
 *       failover transport, which the driver does not use.
 * </ul>
 */
public final class ActiveMqTransport implements Transport, AutoCloseable {

    private static final String SYSTEM = "ActiveMQ Classic";

    static final TransportCapabilities CAPABILITIES = new TransportCapabilities(
            Set.of(Guarantee.AT_MOST_ONCE, Guarantee.AT_LEAST_ONCE, Guarantee.TRANSACTED),
            DeduplicationScope.NONE,
            Set.of(OrderingScope.NONE, OrderingScope.GROUP, OrderingScope.SUBSCRIPTION),
            Set.of(PrefetchBound.MESSAGES),
            Map.of(
                    ActiveMqKinds.QUEUE,
                    new SubscriptionCapabilities(
                            Set.of(OrderingScope.NONE, OrderingScope.GROUP, OrderingScope.SUBSCRIPTION),
                            SettlementScope.RECEIVER,
                            true,
                            SystemRetry.NONE,
                            true)),
            true);

    private final ClusterContext cluster;
    private final Links links;

    public ActiveMqTransport(ClusterContext cluster) {
        this.cluster = cluster;
        this.links = new Links(cluster);
    }

    @Override
    public TransportCapabilities capabilities() {
        return CAPABILITIES;
    }

    @Override
    public AutoCloseable watch(LinkListener listener) {
        return links.watch(listener);
    }

    @Override
    public Receiver receiver(ResourceId subscription, Scope scope, ReceiverOptions options) {
        Targets.requireQueue(subscription);
        Declared.require(
                SYSTEM,
                CAPABILITIES,
                options.guarantee(),
                DeduplicationScope.NONE,
                OrderingScope.NONE,
                Set.of(OrderingScope.NONE));
        cluster.nodes(scope);
        String selector = Selectors.bounded(Selectors.of(options.filter()), options.producedAtOrBefore());
        return links.track(OpenWireReceiver.open(
                links,
                scope,
                UUID.randomUUID().toString(),
                subscription,
                selector,
                options,
                options.flow().prefetchMessages(),
                Optional::empty));
    }

    @Override
    public Sender sender(SendTarget target, Scope scope, SenderOptions options) {
        Declared.require(
                SYSTEM,
                CAPABILITIES,
                options.guarantee(),
                options.deduplication(),
                options.ordering(),
                CAPABILITIES.orderings());
        cluster.nodes(scope);
        return links.track(OpenWireSender.open(links, scope, Targets.resolve(target), options));
    }

    @Override
    public Processor process(ResourceId subscription, Scope scope, ProcessorOptions asked, MessageHandler handler) {
        Targets.requireQueue(subscription);
        SubscriptionCapabilities queue = CAPABILITIES.subscription(subscription.kind());
        Retries.Resolved retry = Retries.resolve(asked.retry(), queue.retry(), asked.ordering());
        ProcessorOptions options = asked.withRetry(retry.policy());
        Declared.require(
                SYSTEM,
                CAPABILITIES,
                options.receive().guarantee(),
                DeduplicationScope.NONE,
                options.ordering(),
                queue.orderings());
        cluster.nodes(scope);
        String selector = Selectors.bounded(
                Selectors.of(options.receive().filter()), options.receive().producedAtOrBefore());
        String id = UUID.randomUUID().toString();
        OpenWireLanes lanes = new OpenWireLanes(
                links,
                scope,
                id,
                subscription,
                selector,
                options,
                dead -> sender(dead, scope, SenderOptions.defaults()));
        NodeHandle first = cluster.dialOrder(scope).getFirst();
        OperationInfo info = links.info(OperationType.PROCESS, subscription, Optional.of(subscription), first, 1);
        try {
            return links.track(new OpenWireProcessor(
                    links,
                    ProcessorEngine.start(id, options, retry.inPlace(), info, links.engine(), lanes, handler),
                    lanes));
        } catch (RuntimeException e) {
            lanes.close();
            throw e;
        }
    }

    /** Closes every link this transport opened. */
    @Override
    public void close() {
        links.close();
    }
}
