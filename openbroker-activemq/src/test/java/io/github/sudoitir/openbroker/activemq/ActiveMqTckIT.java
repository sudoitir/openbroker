package io.github.sudoitir.openbroker.activemq;

import io.github.sudoitir.openbroker.tck.OpenBrokerTck;
import io.github.sudoitir.openbroker.tck.TckEnvironment;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

/**
 * The management TCK against one ActiveMQ Classic broker of the image the build names ({@code activemq.image}); {@link
 * ActiveMqMessagingTckIT} runs the messaging TCK against the same fixture.
 */
@Testcontainers
class ActiveMqTckIT extends OpenBrokerTck {

    private static final TestPki PKI = new TestPki();

    @Container
    static final GenericContainer<?> BROKER = TestBroker.container(PKI);

    @Override
    protected TckEnvironment environment() {
        return new ActiveMqTckEnvironment(BROKER);
    }
}
