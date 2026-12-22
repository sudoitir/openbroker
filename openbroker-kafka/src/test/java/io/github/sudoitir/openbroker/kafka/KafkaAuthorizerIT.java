package io.github.sudoitir.openbroker.kafka;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.sudoitir.openbroker.BrokerDrivers;
import io.github.sudoitir.openbroker.ClusterConnection;
import io.github.sudoitir.openbroker.ClusterSpec;
import io.github.sudoitir.openbroker.ConnectOptions;
import io.github.sudoitir.openbroker.ConnectRequest;
import io.github.sudoitir.openbroker.CredentialSource;
import io.github.sudoitir.openbroker.Endpoint;
import io.github.sudoitir.openbroker.NodeId;
import io.github.sudoitir.openbroker.NodeSpec;
import io.github.sudoitir.openbroker.Plane;
import io.github.sudoitir.openbroker.access.Assessment;
import io.github.sudoitir.openbroker.kafka.admin.KafkaAccess;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.testcontainers.kafka.KafkaContainer;

/** The authorizer capability on a cluster that runs one and on a broker that does not. */
class KafkaAuthorizerIT {

    @Test
    void aClusterWithAnAuthorizerSaysSo() {
        try (BrokerDrivers drivers = BrokerDrivers.load();
                ClusterConnection connection = Kafka.connect(drivers, KafkaTestCluster.shared())) {
            Assessment assessment = connection.access().probe().of(KafkaAccess.AUTHORIZER);
            assertThat(assessment.status()).isEqualTo(Assessment.Status.AVAILABLE);
        }
    }

    @Test
    void aBrokerWithoutAnAuthorizerIsUnavailableWithItsRemedy() {
        try (KafkaContainer broker = KafkaTestCluster.kraftBroker(KafkaTestCluster.kraftImage());
                BrokerDrivers drivers = BrokerDrivers.load()) {
            broker.start();
            ClusterSpec spec = new ClusterSpec(
                    List.of(new NodeSpec(
                            NodeId.of("1"),
                            List.of(Endpoint.of(Plane.DATA, KafkaOptions.PROTOCOL, broker.getBootstrapServers())))),
                    List.of(),
                    Map.of());
            try (ClusterConnection connection = drivers.connect(
                    new ConnectRequest(KafkaDriver.SYSTEM, spec, CredentialSource.none(), ConnectOptions.defaults()))) {
                Assessment assessment = connection.access().probe().of(KafkaAccess.AUTHORIZER);
                assertThat(assessment.status()).isEqualTo(Assessment.Status.UNAVAILABLE);
                assertThat(assessment.remedy()).isPresent();
                assertThat(assessment.remedy().get().snippet()).contains("authorizer.class.name");
            }
        }
    }
}
