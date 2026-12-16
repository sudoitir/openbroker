package io.github.sudoitir.openbroker.activemq.internal;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.sudoitir.openbroker.BrokerException;
import io.github.sudoitir.openbroker.Status;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class NamesTest {

    @Test
    void aPlainNameIsReturned() {
        assertThat(Names.requireSimple("queue", "orders.eu-1")).isEqualTo("orders.eu-1");
    }

    @ParameterizedTest
    @ValueSource(strings = {"a,b", "orders?consumer.exclusive=true", "queue://other", " ", "a.*", ">", "a.>.b"})
    void namesThatChangeWhatTheBrokerDoesAreRefused(String name) {
        assertThatThrownBy(() -> Names.requireSimple("queue", name))
                .isInstanceOfSatisfying(
                        BrokerException.class, e -> assertThat(e.status()).isEqualTo(Status.INVALID_ARGUMENT));
    }
}
