package io.github.sudoitir.openbroker.kafka.connect;

import io.github.sudoitir.openbroker.kafka.KafkaTestCluster;
import java.time.Duration;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.images.builder.Transferable;

/**
 * A real Kafka Connect worker in distributed mode, on the test cluster's network. It is the Apache Kafka image run
 * with {@code connect-distributed.sh}, which ships the file and mirror connectors; only those two are put on its plugin
 * path, because scanning every jar the image carries takes minutes.
 */
final class ConnectWorker implements AutoCloseable {

    private static final int PORT = 8083;

    private static final String SCRIPT = """
            mkdir -p /tmp/plugins
            ln -s /opt/kafka/libs/connect-file-[0-9]*.jar /tmp/plugins/
            ln -s /opt/kafka/libs/connect-mirror-[0-9]*.jar /tmp/plugins/
            exec /opt/kafka/bin/connect-distributed.sh /tmp/worker.properties
            """;

    private final GenericContainer<?> container;

    ConnectWorker(KafkaTestCluster kafka) {
        String properties = """
                bootstrap.servers=%s
                group.id=openbroker-connect-it
                key.converter=org.apache.kafka.connect.json.JsonConverter
                value.converter=org.apache.kafka.connect.json.JsonConverter
                key.converter.schemas.enable=false
                value.converter.schemas.enable=false
                offset.storage.topic=connect-offsets
                offset.storage.replication.factor=3
                config.storage.topic=connect-configs
                config.storage.replication.factor=3
                status.storage.topic=connect-status
                status.storage.replication.factor=3
                plugin.path=/tmp/plugins
                listeners=http://0.0.0.0:%d
                rest.advertised.host.name=connect
                rest.advertised.port=%d
                """.formatted(kafka.internalBootstrapServers(), PORT, PORT);
        container = new GenericContainer<>(KafkaTestCluster.kraftImage())
                .withNetwork(kafka.network())
                .withNetworkAliases("connect")
                .withEnv("KAFKA_HEAP_OPTS", "-Xms128m -Xmx512m")
                .withCopyToContainer(Transferable.of(properties), "/tmp/worker.properties")
                .withCopyToContainer(Transferable.of(SCRIPT), "/tmp/run.sh")
                .withCreateContainerCmdModifier(cmd -> cmd.withEntrypoint("sh", "/tmp/run.sh"))
                .withExposedPorts(PORT)
                .waitingFor(
                        // GET / and /connectors answer before the worker has joined its group. A connector's settings
                        // are read by the thread that joins it, so an answer to that means the worker is ready.
                        Wait.forHttp("/connectors/none/config")
                                .forPort(PORT)
                                .forStatusCode(404)
                                .forResponsePredicate(body -> body.contains("Connector none not found"))
                                .withStartupTimeout(Duration.ofMinutes(3)));
        container.start();
    }

    /** The REST URL as a client outside Docker reaches it. */
    String url() {
        return "http://" + container.getHost() + ":" + container.getMappedPort(PORT);
    }

    @Override
    public void close() {
        container.stop();
    }
}
