package io.github.sudoitir.openbroker.activemq.internal.openwire;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.sudoitir.openbroker.BrokerException;
import io.github.sudoitir.openbroker.Status;
import io.github.sudoitir.openbroker.activemq.ActiveMqKinds;
import io.github.sudoitir.openbroker.model.ResourceId;
import io.github.sudoitir.openbroker.model.ResourcePath;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class DestinationNamesTest {

    private static ResourceId queue(String name) {
        return new ResourceId(ActiveMqKinds.QUEUE, ResourcePath.of(name));
    }

    @Test
    void aPlainNameBecomesAQueueWithThatName() {
        assertThat(DestinationNames.queue(queue("orders.eu-1")).getPhysicalName())
                .isEqualTo("orders.eu-1");
    }

    @Test
    void aTopicIdBecomesATopic() {
        ResourceId topic = new ResourceId(ActiveMqKinds.TOPIC, ResourcePath.of("prices"));
        assertThat(DestinationNames.topic(topic).isTopic()).isTrue();
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "a,b",
                "orders?consumer.exclusive=true",
                "queue://other",
                " ",
                "tck.>",
                "tck.*",
                ">",
                "a.*.b",
                "a.>"
            })
    void aNameThatMeansMoreThanOneQueueIsRefusedBeforeTheClientParsesIt(String name) {
        assertThatThrownBy(() -> DestinationNames.queue(queue(name)))
                .isInstanceOfSatisfying(
                        BrokerException.class, e -> assertThat(e.status()).isEqualTo(Status.INVALID_ARGUMENT));
    }

    @Test
    void aNameWithAStarInsideASegmentIsAPlainName() {
        assertThat(DestinationNames.queue(queue("a*b")).getPhysicalName()).isEqualTo("a*b");
    }

    @Test
    void aResourceOfAnotherKindIsRefused() {
        ResourceId topic = new ResourceId(ActiveMqKinds.TOPIC, ResourcePath.of("prices"));
        assertThatThrownBy(() -> DestinationNames.queue(topic))
                .isInstanceOfSatisfying(
                        BrokerException.class, e -> assertThat(e.status()).isEqualTo(Status.INVALID_ARGUMENT));
    }
}
