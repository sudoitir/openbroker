package io.github.sudoitir.openbroker.activemq;

import io.github.sudoitir.openbroker.ConnectOptions;
import io.github.sudoitir.openbroker.ConnectRequest;
import io.github.sudoitir.openbroker.Endpoint;
import io.github.sudoitir.openbroker.NodeId;
import io.github.sudoitir.openbroker.NodeSpec;
import io.github.sudoitir.openbroker.Plane;
import io.github.sudoitir.openbroker.messaging.MessageFilter;
import io.github.sudoitir.openbroker.model.AttributeKey;
import io.github.sudoitir.openbroker.model.Attributes;
import io.github.sudoitir.openbroker.model.KindId;
import io.github.sudoitir.openbroker.model.MetricKeys;
import io.github.sudoitir.openbroker.model.MetricValue;
import io.github.sudoitir.openbroker.model.ResourceId;
import io.github.sudoitir.openbroker.model.ResourcePath;
import io.github.sudoitir.openbroker.model.StandardAttributes;
import io.github.sudoitir.openbroker.spi.BrokerDriver;
import io.github.sudoitir.openbroker.tck.TckEnvironment;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import org.testcontainers.containers.GenericContainer;

/** What the TCK needs to know of the {@link TestBroker}: how to reach it, and the queues, filters and accounts to use. */
final class ActiveMqTckEnvironment implements TckEnvironment {

    private final GenericContainer<?> broker;

    ActiveMqTckEnvironment(GenericContainer<?> broker) {
        this.broker = broker;
    }

    @Override
    public BrokerDriver driver() {
        return new ActiveMqDriver();
    }

    @Override
    public ConnectRequest request() {
        return TestBroker.request(broker, TestBroker.USER, TestBroker.PASSWORD);
    }

    @Override
    public ConnectRequest requestWithWrongPassword(String wrongPassword) {
        return TestBroker.request(broker, TestBroker.USER, wrongPassword);
    }

    @Override
    public Optional<ConnectRequest> restrictedRequest() {
        return Optional.of(TestBroker.request(broker, TestBroker.RESTRICTED_USER, TestBroker.RESTRICTED_PASSWORD));
    }

    @Override
    public Optional<ConnectRequest> requestToAddress(String host, int port) {
        NodeSpec node = new NodeSpec(
                NodeId.of("primary"),
                List.of(
                        Endpoint.of(Plane.DATA, ActiveMqOptions.OPENWIRE, "tcp://" + host + ":" + port),
                        Endpoint.of(
                                Plane.MANAGEMENT,
                                ActiveMqOptions.JOLOKIA,
                                "http://" + host + ":" + port + "/api/jolokia")));
        return Optional.of(
                TestBroker.request(List.of(node), TestBroker.USER, TestBroker.PASSWORD, ConnectOptions.defaults()));
    }

    @Override
    public Set<AttributeKey<MetricValue>> nodeMeasures() {
        // The broker MBean always reports its memory and store limits and how much of each is in use.
        return Set.of(
                MetricKeys.NODE_MEMORY_USED,
                MetricKeys.NODE_MEMORY_LIMIT,
                MetricKeys.NODE_STORE_USED,
                MetricKeys.NODE_STORE_LIMIT,
                MetricKeys.NODE_CONNECTION_COUNT,
                MetricKeys.NODE_UPTIME);
    }

    @Override
    public KindId subscriptionKind() {
        return ActiveMqKinds.QUEUE;
    }

    @Override
    public ResourceId subscriptionId(String name) {
        return new ResourceId(ActiveMqKinds.QUEUE, ResourcePath.of(name));
    }

    @Override
    public Attributes subscriptionAttributes(String name) {
        return Attributes.builder().put(StandardAttributes.DURABLE, true).build();
    }

    @Override
    public MessageFilter nativeEquals(String name, String value) {
        return ActiveMqFilters.selector(name + " = '" + value.replace("'", "''") + "'");
    }

    @Override
    public String nativeDialect() {
        return ActiveMqFilters.DIALECT;
    }
}
