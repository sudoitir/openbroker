package io.github.sudoitir.openbroker.activemq;

import io.github.sudoitir.openbroker.tck.MessagingTck;
import io.github.sudoitir.openbroker.tck.TckEnvironment;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

/**
 * The messaging TCK against one ActiveMQ Classic broker of the image the build names ({@code activemq.image}). The
 * broker is {@link TestBroker}: the image's defaults plus an account that may use only {@code tck.*}, and none of
 * {@code tck.denied.*}.
 */
@Testcontainers
class ActiveMqMessagingTckIT extends MessagingTck {

    private static final TestPki PKI = new TestPki();

    @Container
    static final GenericContainer<?> BROKER = TestBroker.container(PKI);

    @Override
    protected TckEnvironment environment() {
        return new ActiveMqTckEnvironment(BROKER);
    }
}
