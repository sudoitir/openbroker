package io.github.sudoitir.openbroker.kafka;

import io.github.sudoitir.openbroker.ClusterSpec;
import io.github.sudoitir.openbroker.ConnectOptions;
import io.github.sudoitir.openbroker.ConnectRequest;
import io.github.sudoitir.openbroker.CredentialSource;
import io.github.sudoitir.openbroker.Credentials;
import io.github.sudoitir.openbroker.Endpoint;
import io.github.sudoitir.openbroker.Plane;
import io.github.sudoitir.openbroker.kafka.admin.KafkaKinds;
import io.github.sudoitir.openbroker.kafka.codec.RecordCodec;
import io.github.sudoitir.openbroker.messaging.Message;
import io.github.sudoitir.openbroker.messaging.MessageFilter;
import io.github.sudoitir.openbroker.model.Attributes;
import io.github.sudoitir.openbroker.model.KindId;
import io.github.sudoitir.openbroker.model.PartitionId;
import io.github.sudoitir.openbroker.model.ResourceId;
import io.github.sudoitir.openbroker.model.ResourcePath;
import io.github.sudoitir.openbroker.model.Shard;
import io.github.sudoitir.openbroker.spi.BrokerDriver;
import io.github.sudoitir.openbroker.tck.TckEnvironment;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ExecutionException;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.apache.kafka.common.serialization.ByteArraySerializer;

/**
 * What the TCKs ask of the Kafka driver: a subscription is a consumer group on a topic; making one
 * makes the topic and starts the group at the beginning of it. The transport cases are skipped until
 * the connection offers a transport. The cluster is the caller's.
 */
final class KafkaTckEnvironment implements TckEnvironment {

    private final Supplier<ConnectRequest> request;

    KafkaTckEnvironment(Supplier<ConnectRequest> request) {
        this.request = request;
    }

    @Override
    public BrokerDriver driver() {
        return new KafkaDriver();
    }

    @Override
    public ConnectRequest request() {
        return request.get();
    }

    @Override
    public ConnectRequest requestWithWrongPassword(String wrongPassword) {
        return new ConnectRequest(
                KafkaDriver.SYSTEM,
                KafkaSaslBroker.spec(),
                CredentialSource.of(Credentials.usernamePassword(KafkaSaslBroker.USER, wrongPassword)),
                ConnectOptions.defaults());
    }

    @Override
    public Optional<ConnectRequest> requestToAddress(String host, int port) {
        return Optional.of(new ConnectRequest(
                KafkaDriver.SYSTEM,
                new ClusterSpec(
                        List.of(),
                        List.of(Endpoint.of(Plane.DATA, KafkaOptions.PROTOCOL, host + ":" + port)),
                        Map.of()),
                CredentialSource.none(),
                ConnectOptions.defaults()));
    }

    @Override
    public KindId subscriptionKind() {
        return KafkaKinds.GROUP_TOPIC;
    }

    @Override
    public ResourceId subscriptionId(String name) {
        return new ResourceId(KafkaKinds.GROUP_TOPIC, ResourcePath.of(name + "-group", name));
    }

    @Override
    public Attributes subscriptionAttributes(String name) {
        return Attributes.empty();
    }

    @Override
    public Shard browseShard(ResourceId subscription) {
        return Shard.partition(PartitionId.of("0"));
    }

    @Override
    public MessageFilter nativeEquals(String name, String value) {
        return new MessageFilter(nativeDialect(), name + "=" + value);
    }

    @Override
    public boolean nativeEquals(Message read, Message copied) {
        return TckEnvironment.super.nativeEquals(read, copied)
                && read.extensions()
                        .get(RecordCodec.EXTENSION)
                        .raw(RecordCodec.HEADERS)
                        .equals(copied.extensions().get(RecordCodec.EXTENSION).raw(RecordCodec.HEADERS));
    }

    /** A record with a repeated header, a header that is not text, a header with no value, and a record with no value. */
    @Override
    public int seedNativeMessages(ResourceId subscription) {
        ClusterSpec cluster = request().cluster();
        String bootstrap =
                cluster.clusterEndpoints().stream().map(Endpoint::address).collect(Collectors.joining(","));
        Map<String, Object> config = Map.of("bootstrap.servers", bootstrap, "acks", "all", "enable.idempotence", true);
        try (KafkaProducer<byte[], byte[]> producer =
                new KafkaProducer<>(config, new ByteArraySerializer(), new ByteArraySerializer())) {
            ProducerRecord<byte[], byte[]> headed = new ProducerRecord<>(
                    subscription.name(),
                    null,
                    "k".getBytes(StandardCharsets.UTF_8),
                    "v".getBytes(StandardCharsets.UTF_8));
            headed.headers().add(new RecordHeader("trace", "a".getBytes(StandardCharsets.UTF_8)));
            headed.headers().add(new RecordHeader("trace", "b".getBytes(StandardCharsets.UTF_8)));
            headed.headers().add(new RecordHeader("binary", new byte[] {(byte) 0xFF, (byte) 0xFE}));
            headed.headers().add(new RecordHeader("empty", null));
            ProducerRecord<byte[], byte[]> tombstone =
                    new ProducerRecord<>(subscription.name(), null, "gone".getBytes(StandardCharsets.UTF_8), null);
            producer.send(headed).get();
            producer.send(tombstone).get();
        } catch (InterruptedException | ExecutionException e) {
            throw new IllegalStateException("The native records were not written", e);
        }
        return 2;
    }

    @Override
    public String nativeDialect() {
        // Kafka filters nowhere, so no case that needs a native filter runs.
        return "kafka.none";
    }
}
