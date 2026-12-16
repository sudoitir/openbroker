package io.github.sudoitir.openbroker.activemq;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.sudoitir.openbroker.BrokerException;
import io.github.sudoitir.openbroker.ClusterSpec;
import io.github.sudoitir.openbroker.Dispatch;
import io.github.sudoitir.openbroker.Endpoint;
import io.github.sudoitir.openbroker.NodeId;
import io.github.sudoitir.openbroker.NodeSpec;
import io.github.sudoitir.openbroker.OptionSpec;
import io.github.sudoitir.openbroker.Plane;
import io.github.sudoitir.openbroker.Status;
import io.github.sudoitir.openbroker.spi.BrokerDriver;
import java.util.List;
import java.util.Map;
import java.util.ServiceLoader;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class ActiveMqDriverTest {

    private static NodeSpec node(String id, Endpoint... endpoints) {
        return new NodeSpec(NodeId.of(id), List.of(endpoints));
    }

    private static Endpoint openwire(String address) {
        return Endpoint.of(Plane.DATA, "openwire", address);
    }

    private static Endpoint jolokia(String address) {
        return Endpoint.of(Plane.MANAGEMENT, "jolokia", address);
    }

    private static void assertRefused(ClusterSpec spec, String fragment) {
        assertThatThrownBy(() -> ActiveMqDriver.requireShape(spec)).isInstanceOfSatisfying(BrokerException.class, e -> {
            assertThat(e.status()).isEqualTo(Status.INVALID_ARGUMENT);
            assertThat(e.dispatch()).isEqualTo(Dispatch.NOT_SENT);
            assertThat(e.getMessage()).contains(fragment);
        });
    }

    @Test
    void theDriverIsRegisteredThroughTheServiceLoader() {
        assertThat(ServiceLoader.load(BrokerDriver.class))
                .anyMatch(d -> d instanceof ActiveMqDriver && d.system().id().equals("activemq"));
    }

    @Test
    void theDriverDescribesActiveMqClassic() {
        ActiveMqDriver driver = new ActiveMqDriver();
        assertThat(driver.system().name()).isEqualTo("Apache ActiveMQ Classic");
        assertThat(driver.system().supportedVersions()).isEqualTo("[5.18.0,)");
        assertThat(driver.system().filterDialects()).containsExactly("activemq.selector");
        assertThat(driver.schema().options()).extracting(OptionSpec::key).containsExactly("activemq.watch_interval");
        assertThat(driver.schema().options()).noneMatch(OptionSpec::sensitive);
    }

    @Test
    void aNodeWithOnlyAnOpenWireEndpointIsAccepted() {
        ClusterSpec dataOnly = ClusterSpec.ofNodes(List.of(node("primary", openwire("tcp://localhost:61616"))));
        assertThatCode(() -> ActiveMqDriver.requireShape(dataOnly)).doesNotThrowAnyException();
    }

    @Test
    void aSharedStorePairWithManagementIsAccepted() {
        ClusterSpec pair = ClusterSpec.ofNodes(List.of(
                node("a", openwire("ssl://a:61617"), jolokia("https://a:8161/api/jolokia")),
                node("b", openwire("ssl://b:61617"), jolokia("https://b:8161/api/jolokia"))));
        assertThatCode(() -> ActiveMqDriver.requireShape(pair)).doesNotThrowAnyException();
    }

    @Test
    void aNodeWithoutOpenWireIsRefused() {
        assertRefused(
                ClusterSpec.ofNodes(List.of(node("a", jolokia("http://a:8161/api/jolokia")))), "openwire endpoint");
        assertRefused(ClusterSpec.ofNodes(List.of()), "at least one node");
    }

    @Test
    void clusterWideEndpointsAreRefused() {
        ClusterSpec spec = new ClusterSpec(
                List.of(node("a", openwire("tcp://a:61616"))), List.of(openwire("tcp://b:61616")), Map.of());
        assertRefused(spec, "shared-store group");
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "failover:(tcp://a:61616)",
                "tcp://a:61616?trace=true",
                "vm://localhost",
                "discovery:(multicast://default)",
                "nio://a:61616",
                "tcp://a:61616/path",
                "tcp://a"
            })
    void openWireAddressesThatAreNotPlainTcpOrSslAreRefused(String address) {
        assertRefused(ClusterSpec.ofNodes(List.of(node("a", openwire(address)))), "tcp://host:port");
    }

    @Test
    void otherProtocolsAndPlainManagementAddressesAreRefused() {
        assertRefused(
                ClusterSpec.ofNodes(
                        List.of(node("a", openwire("tcp://a:61616"), Endpoint.of(Plane.DATA, "amqp", "a")))),
                "protocol 'amqp'");
        assertRefused(
                ClusterSpec.ofNodes(List.of(node("a", openwire("tcp://a:61616"), jolokia("ftp://a:8161")))),
                "http or https");
    }

    @Test
    void aWatchIntervalUnderOneSecondIsRefused() {
        ClusterSpec spec = ClusterSpec.ofNodes(List.of(node("a", openwire("tcp://a:61616"))))
                .withOptions(Map.of("activemq.watch_interval", "PT0.5S"));
        assertRefused(spec, "activemq.watch_interval");
    }
}
