package io.github.sudoitir.openbroker.kafka.schema;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.sudoitir.openbroker.ClusterConnection;
import io.github.sudoitir.openbroker.messaging.MessageBody;
import io.github.sudoitir.openbroker.operation.Precondition;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/** A schema registered first, then a record encoded against it and decoded back, for each registered serde. */
class SchemaRoundTripIT {

    private static final Map<String, SchemaType> TYPES =
            Map.of("avro", SchemaType.AVRO, "protobuf", SchemaType.PROTOBUF, "json", SchemaType.JSON);
    private static final Map<String, String> SCHEMAS = Map.of(
            "avro",
            "{\"type\":\"record\",\"name\":\"R\",\"fields\":[{\"name\":\"city\",\"type\":\"string\"},"
                    + "{\"name\":\"count\",\"type\":\"long\"},{\"name\":\"open\",\"type\":\"boolean\"}]}",
            "protobuf",
            "syntax = \"proto3\";\nmessage Record {\n  optional string city = 1;\n  optional int64 count = 2;\n"
                    + "  optional bool open = 3;\n}\n",
            "json",
            "{\"type\":\"object\",\"properties\":{\"city\":{\"type\":\"string\"},\"count\":{\"type\":\"integer\"},"
                    + "\"open\":{\"type\":\"boolean\"}}}");

    @BeforeAll
    static void start() {
        SchemaRegistrySupport.start();
    }

    @Test
    void avroProtobufAndJsonReadBack() {
        Map<String, Object> record = Map.of("city", "Shiraz", "count", 3L, "open", true);
        try (ClusterConnection connection = SchemaRegistrySupport.connect(SchemaRegistrySupport.confluent(null))) {
            SchemaCatalog catalog = connection.unwrap(SchemaCatalog.class).orElseThrow();
            for (String serde : new String[] {"avro", "protobuf", "json"}) {
                String subject = SchemaRegistrySupport.subject();
                SubjectVersion registered =
                        catalog.register(subject, TYPES.get(serde), SCHEMAS.get(serde), Precondition.none());
                List<Integer> before = SchemaRegistrySupport.versions(catalog, subject);

                Encoded encoded = catalog.encode(serde, subject, EncodeOptions.latest(), record);

                assertThat(encoded.schemaId()).isEqualTo(registered.id());
                assertThat(encoded.version()).isEqualTo(registered.version());
                assertThat(SchemaRegistrySupport.versions(catalog, subject)).isEqualTo(before);
                DecodedRecord decoded = catalog.decode(serde, MessageBody.of(encoded.bytes()));
                assertThat(decoded).isInstanceOf(DecodedRecord.Decoded.class);
                assertThat(((DecodedRecord.Decoded) decoded).record()).isEqualTo(record);
            }
        }
    }

    @Test
    void bytesReadBackAndAnUnregisteredSubjectIsNotCreated() {
        try (ClusterConnection connection = SchemaRegistrySupport.connect(SchemaRegistrySupport.confluent(null))) {
            SchemaCatalog catalog = connection.unwrap(SchemaCatalog.class).orElseThrow();
            String subject = SchemaRegistrySupport.subject();
            catalog.register(
                    subject,
                    SchemaType.AVRO,
                    "{\"type\":\"record\",\"name\":\"B\",\"fields\":[{\"name\":\"blob\",\"type\":\"bytes\"}]}",
                    Precondition.none());
            Encoded encoded =
                    catalog.encode("avro", subject, EncodeOptions.latest(), Map.of("blob", new byte[] {4, 5}));
            DecodedRecord decoded = catalog.decode("avro", MessageBody.of(encoded.bytes()));
            assertThat((byte[]) ((Map<?, ?>) ((DecodedRecord.Decoded) decoded).record()).get("blob"))
                    .isEqualTo(new byte[] {4, 5});

            String empty = SchemaRegistrySupport.subject();
            try {
                catalog.encode("avro", empty, EncodeOptions.latest(), Map.of("blob", new byte[] {1}));
            } catch (io.github.sudoitir.openbroker.BrokerException expected) {
                assertThat(expected.status()).isEqualTo(io.github.sudoitir.openbroker.Status.NOT_FOUND);
            }
            assertThat(SchemaRegistrySupport.versions(catalog, empty)).isEmpty();
        }
    }
}
