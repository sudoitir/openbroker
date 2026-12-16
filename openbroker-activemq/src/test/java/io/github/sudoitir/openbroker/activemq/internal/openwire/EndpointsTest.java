package io.github.sudoitir.openbroker.activemq.internal.openwire;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.sudoitir.openbroker.BrokerException;
import io.github.sudoitir.openbroker.Dispatch;
import io.github.sudoitir.openbroker.Status;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class EndpointsTest {

    @Test
    void aPlainAddressIsParsed() {
        Endpoints.Endpoint tcp = Endpoints.parse("tcp://broker-1:61616");
        assertThat(tcp.tls()).isFalse();
        assertThat(tcp.host()).isEqualTo("broker-1");
        assertThat(tcp.port()).isEqualTo(61616);
        assertThat(Endpoints.parse("ssl://10.0.0.5:61617").tls()).isTrue();
    }

    @Test
    void anIpv6HostIsKeptWithoutItsBrackets() {
        Endpoints.Endpoint endpoint = Endpoints.parse("tcp://[::1]:61616");
        assertThat(endpoint.host()).isEqualTo("::1");
        assertThat(endpoint.address()).isEqualTo("tcp://[::1]:61616");
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "failover:(tcp://a:61616,tcp://b:61616)",
                "failover://(tcp://a:61616)",
                "vm://localhost",
                "discovery:(multicast://default)",
                "masterslave:(tcp://a:61616,tcp://b:61616)",
                "nio://a:61616",
                "auto://a:61616",
                "tcp://a:61616?wireFormat.maxFrameSize=1",
                "tcp://a:61616?socket.verifyHostName=false",
                "tcp://user:secret@a:61616",
                "tcp://a:61616/path",
                "tcp://a:61616#fragment",
                "tcp://a",
                "tcp://a:0",
                "tcp://a:70000",
                "tcp://:61616",
                "tcp:a:61616",
                "a:61616",
                ""
            })
    void everyOtherFormIsRefusedBeforeItReachesTheClient(String address) {
        assertThatThrownBy(() -> Endpoints.parse(address)).isInstanceOfSatisfying(BrokerException.class, e -> {
            assertThat(e.status()).isEqualTo(Status.INVALID_ARGUMENT);
            assertThat(e.dispatch()).isEqualTo(Dispatch.NOT_SENT);
        });
    }

    @Test
    void aRefusalNeverEchoesTheAddress() {
        assertThatThrownBy(() -> Endpoints.parse("tcp://user:hunter2@a:61616")).hasMessageNotContaining("hunter2");
    }
}
