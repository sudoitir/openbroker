package io.github.sudoitir.openbroker.kafka;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.sudoitir.openbroker.OptionSpec;
import io.github.sudoitir.openbroker.spi.BrokerDriver;
import java.util.ServiceLoader;
import org.junit.jupiter.api.Test;

class KafkaDriverTest {

    @Test
    void theDriverIsRegisteredThroughTheServiceLoader() {
        assertThat(ServiceLoader.load(BrokerDriver.class))
                .anyMatch(d -> d instanceof KafkaDriver && d.system().id().equals("kafka"));
    }

    @Test
    void theDriverSupportsKafka21AndLater() {
        assertThat(new KafkaDriver().system().supportedVersions()).isEqualTo("[2.1.0,)");
    }

    @Test
    void theSchemaDescribesTheConnectionTheSchemaRegistryAndTheConnectCluster() {
        assertThat(new KafkaDriver().schema().options())
                .extracting(OptionSpec::key)
                .containsExactly(
                        "security.protocol",
                        "sasl.mechanism",
                        "client.id",
                        "broker.hosts",
                        "watch.interval",
                        "setup.grace",
                        "registry.kind",
                        "registry.url",
                        "registry.credentials",
                        "connect.url",
                        "connect.credentials");
        assertThat(new KafkaDriver()
                        .schema()
                        .option("security.protocol")
                        .orElseThrow()
                        .allowedValues())
                .containsExactly("PLAINTEXT", "SSL", "SASL_PLAINTEXT", "SASL_SSL");
    }

    /** The registry and Connect credentials are the sensitive options: never logged, shown or returned. */
    @Test
    void onlyTheEndpointCredentialsAreSensitive() {
        assertThat(new KafkaDriver().schema().options())
                .filteredOn(OptionSpec::sensitive)
                .extracting(OptionSpec::key)
                .containsExactly("registry.credentials", "connect.credentials");
    }
}
