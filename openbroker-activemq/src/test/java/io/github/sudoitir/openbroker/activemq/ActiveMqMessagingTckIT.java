package io.github.sudoitir.openbroker.activemq;

import io.github.sudoitir.openbroker.ConnectRequest;
import io.github.sudoitir.openbroker.messaging.MessageFilter;
import io.github.sudoitir.openbroker.model.Attributes;
import io.github.sudoitir.openbroker.model.KindId;
import io.github.sudoitir.openbroker.model.ResourceId;
import io.github.sudoitir.openbroker.model.ResourcePath;
import io.github.sudoitir.openbroker.model.StandardAttributes;
import io.github.sudoitir.openbroker.spi.BrokerDriver;
import io.github.sudoitir.openbroker.tck.MessagingTck;
import io.github.sudoitir.openbroker.tck.TckEnvironment;
import java.util.Optional;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

/**
 * The messaging TCK against one ActiveMQ Classic broker of the image the build names ({@code activemq.image}). The
 * broker is {@link TestBroker}: the image's defaults plus an account that may use only {@code tck.*}.
 */
@Testcontainers
class ActiveMqMessagingTckIT extends MessagingTck {

    private static final TestPki PKI = new TestPki();

    @Container
    static final GenericContainer<?> BROKER = TestBroker.container(PKI);

    @Override
    protected TckEnvironment environment() {
        return new TckEnvironment() {
            @Override
            public BrokerDriver driver() {
                return new ActiveMqDriver();
            }

            @Override
            public ConnectRequest request() {
                return TestBroker.request(BROKER, TestBroker.USER, TestBroker.PASSWORD);
            }

            @Override
            public ConnectRequest requestWithWrongPassword(String wrongPassword) {
                return TestBroker.request(BROKER, TestBroker.USER, wrongPassword);
            }

            @Override
            public Optional<ConnectRequest> restrictedRequest() {
                return Optional.of(
                        TestBroker.request(BROKER, TestBroker.RESTRICTED_USER, TestBroker.RESTRICTED_PASSWORD));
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
                return Attributes.builder()
                        .put(StandardAttributes.DURABLE, true)
                        .build();
            }

            @Override
            public MessageFilter nativeEquals(String name, String value) {
                return ActiveMqFilters.selector(name + " = '" + value.replace("'", "''") + "'");
            }

            @Override
            public String nativeDialect() {
                return ActiveMqFilters.DIALECT;
            }
        };
    }
}
