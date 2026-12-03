package io.github.sudoitir.openbroker.kafka.schema;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.sun.net.httpserver.HttpServer;
import io.github.sudoitir.openbroker.BrokerException;
import io.github.sudoitir.openbroker.Status;
import io.github.sudoitir.openbroker.kafka.admin.KafkaConnection;
import io.github.sudoitir.openbroker.messaging.MessageBody;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

/** Encoding reads the subject's schema and writes nothing to the registry. */
class RegisteredEncodeTest {

    private static final String AVRO_V1 =
            "{\"type\":\"record\",\"name\":\"R\",\"fields\":[{\"name\":\"city\",\"type\":\"string\"}]}";
    private static final String AVRO_V2 =
            "{\"type\":\"record\",\"name\":\"R\",\"fields\":[{\"name\":\"city\",\"type\":\"string\"},"
                    + "{\"name\":\"note\",\"type\":[\"null\",\"string\"],\"default\":null}]}";
    private static final String PROTO = "syntax = \"proto3\";\npackage shop;\n"
            + "message First {\n  optional string city = 1;\n}\n"
            + "message Second {\n  optional int64 count = 1;\n  optional string label = 2;\n}\n";
    private static final String JSON_SCHEMA =
            "{\"type\":\"object\",\"required\":[\"city\"],\"properties\":{\"city\":{\"type\":\"string\"},"
                    + "\"count\":{\"type\":\"integer\"}},\"additionalProperties\":false}";

    private static final String RICH_AVRO = "{\"type\":\"record\",\"name\":\"R\",\"fields\":["
            + "{\"name\":\"tags\",\"type\":{\"type\":\"map\",\"values\":\"string\"},\"default\":{}},"
            + "{\"name\":\"note\",\"type\":[\"string\",\"null\"],\"default\":\"fallback\"},"
            + "{\"name\":\"n\",\"type\":[\"long\",\"int\"]},"
            + "{\"name\":\"amount\",\"type\":{\"type\":\"bytes\",\"logicalType\":\"decimal\",\"precision\":5,\"scale\":2}}]}";
    private static final String RICH_PROTO = "/* package nope; */\nsyntax = \"proto3\";\npackage shop;\n"
            + "message B {\n  optional string v = 1;\n}\n"
            + "message A {\n  optional shop.B b = 1;\n  optional .shop.B c = 2;\n  oneof pick {\n    string x = 3;\n    int64 y = 4;\n  }\n"
            + "  optional uint32 u = 5;\n  optional uint64 w = 6;\n  optional fixed32 f = 7;\n  map<string, string> labels = 8;\n}\n";
    private static final String JSON_META =
            "{\"type\":\"object\",\"properties\":{\"count\":{\"type\":\"integer\"},\"meta\":{\"type\":\"object\",\"additionalProperties\":{\"type\":\"integer\"}}}}";

    private final List<String> requests = new CopyOnWriteArrayList<>();
    private HttpServer server;
    private KafkaConnection connection;
    private SchemaCatalog catalog;

    @BeforeEach
    void start() throws Exception {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", exchange -> {
            String method = exchange.getRequestMethod();
            String path = exchange.getRequestURI().getPath();
            requests.add(method + " " + path);
            int status = 200;
            String body =
                    switch (path) {
                        case "/subjects/avro-value/versions/latest" -> version(12, 2, "AVRO", AVRO_V2);
                        case "/subjects/avro-value/versions/1" -> version(11, 1, "AVRO", AVRO_V1);
                        case "/subjects/proto-value/versions/latest" -> version(21, 1, "PROTOBUF", PROTO);
                        case "/subjects/json-value/versions/latest" -> version(31, 1, "JSON", JSON_SCHEMA);
                        case "/schemas/ids/12" -> "{\"schemaType\":\"AVRO\",\"schema\":" + quote(AVRO_V2) + "}";
                        case "/schemas/ids/11" -> "{\"schemaType\":\"AVRO\",\"schema\":" + quote(AVRO_V1) + "}";
                        case "/schemas/ids/21" -> "{\"schemaType\":\"PROTOBUF\",\"schema\":" + quote(PROTO) + "}";
                        case "/schemas/ids/31" -> "{\"schemaType\":\"JSON\",\"schema\":" + quote(JSON_SCHEMA) + "}";
                        case "/subjects/rich-avro-value/versions/latest" -> version(41, 1, "AVRO", RICH_AVRO);
                        case "/subjects/rich-proto-value/versions/latest" -> version(51, 1, "PROTOBUF", RICH_PROTO);
                        case "/subjects/json-meta-value/versions/latest" -> version(61, 1, "JSON", JSON_META);
                        case "/schemas/ids/41" -> "{\"schemaType\":\"AVRO\",\"schema\":" + quote(RICH_AVRO) + "}";
                        case "/schemas/ids/51" -> "{\"schemaType\":\"PROTOBUF\",\"schema\":" + quote(RICH_PROTO) + "}";
                        default -> {
                            status = 404;
                            yield "{\"error_code\":40401,\"message\":\"not found\"}";
                        }
                    };
            byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().add("Content-Type", "application/json");
            exchange.sendResponseHeaders(status, bytes.length);
            exchange.getResponseBody().write(bytes);
            exchange.close();
        });
        server.start();
        connection = SchemaRegistryNoteTest.connection(server.getAddress().getPort());
        catalog = connection.unwrap(SchemaCatalog.class).orElseThrow();
    }

    @AfterEach
    void stop() {
        connection.close();
        server.stop(0);
    }

    private static String version(int id, int version, String type, String schema) {
        return "{\"id\":" + id + ",\"version\":" + version + ",\"schemaType\":\"" + type + "\",\"schema\":"
                + quote(schema) + "}";
    }

    private static String quote(String text) {
        return JsonMapper.builder().build().writeValueAsString(text);
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> asMap(Object record) {
        return (Map<String, Object>) record;
    }

    private static Object decoded(Encoded encoded, SchemaCatalog catalog, String serde) {
        DecodedRecord read = catalog.decode(serde, MessageBody.of(encoded.bytes()));
        assertThat(read).isInstanceOf(DecodedRecord.Decoded.class);
        return ((DecodedRecord.Decoded) read).record();
    }

    @Test
    void theLatestVersionIsUsedAndReadsBack() {
        Map<String, Object> record = Map.of("city", "Shiraz", "note", "x");
        Encoded encoded = catalog.encode("avro", "avro-value", EncodeOptions.latest(), record);
        assertThat(encoded.version()).isEqualTo(2);
        assertThat(encoded.schemaId()).isEqualTo(12);
        assertThat(encoded.type()).isEqualTo(SchemaType.AVRO);
        assertThat(encoded.validated()).isTrue();
        assertThat(encoded.bytes()[0]).isZero();
        assertThat(decoded(encoded, catalog, "avro")).isEqualTo(record);
        assertThat(encoded.toString()).doesNotContain("Shiraz");
    }

    @Test
    void aNamedVersionIsUsed() {
        Encoded encoded =
                catalog.encode("avro", "avro-value", EncodeOptions.latest().withVersion(1), Map.of("city", "Shiraz"));
        assertThat(encoded.version()).isEqualTo(1);
        assertThat(encoded.schemaId()).isEqualTo(11);
        assertThat(decoded(encoded, catalog, "avro")).isEqualTo(Map.of("city", "Shiraz"));
    }

    @Test
    void aRecordThatDoesNotFitIsRefusedNamingTheField() {
        EncodeOptions latest = EncodeOptions.latest();
        assertThatThrownBy(() -> catalog.encode("avro", "avro-value", latest, Map.of("town", "Shiraz")))
                .isInstanceOf(BrokerException.class)
                .satisfies(e -> {
                    assertThat(((BrokerException) e).status()).isEqualTo(Status.INVALID_ARGUMENT);
                    assertThat(e.getMessage()).contains("town");
                });
        assertThatThrownBy(() -> catalog.encode("avro", "avro-value", latest, Map.of("note", "x")))
                .hasMessageContaining("city");
        assertThatThrownBy(() -> catalog.encode("avro", "avro-value", latest, Map.of("city", 4)))
                .hasMessageContaining("city");
    }

    @Test
    void anUnknownSubjectOrVersionIsNotFound() {
        EncodeOptions latest = EncodeOptions.latest();
        assertThatThrownBy(() -> catalog.encode("avro", "nothing-value", latest, Map.of()))
                .isInstanceOf(BrokerException.class)
                .satisfies(e -> assertThat(((BrokerException) e).status()).isEqualTo(Status.NOT_FOUND));
        EncodeOptions ninth = latest.withVersion(9);
        assertThatThrownBy(() -> catalog.encode("avro", "avro-value", ninth, Map.of("city", "x")))
                .satisfies(e -> assertThat(((BrokerException) e).status()).isEqualTo(Status.NOT_FOUND));
    }

    @Test
    void aSerdeThatDoesNotMatchTheSchemaTypeIsRefused() {
        EncodeOptions latest = EncodeOptions.latest();
        assertThatThrownBy(() -> catalog.encode("json", "avro-value", latest, Map.of("city", "x")))
                .satisfies(e -> assertThat(((BrokerException) e).status()).isEqualTo(Status.INVALID_ARGUMENT));
    }

    @Test
    void protobufWritesTheFirstMessageByDefaultAndTheNamedOneWithItsIndex() {
        Encoded first = catalog.encode("protobuf", "proto-value", EncodeOptions.latest(), Map.of("city", "Shiraz"));
        assertThat(first.messageName()).contains("shop.First");
        assertThat(first.bytes()[5]).isZero();
        assertThat(decoded(first, catalog, "protobuf")).isEqualTo(Map.of("city", "Shiraz"));

        Encoded second = catalog.encode(
                "protobuf",
                "proto-value",
                EncodeOptions.latest().withMessage("shop.Second"),
                Map.of("count", 5L, "label", "a"));
        assertThat(second.messageName()).contains("shop.Second");
        // Confluent framing for a message index other than 0: count 1 (zigzag 2), index 1 (zigzag 2).
        assertThat(Arrays.copyOfRange(second.bytes(), 5, 7)).containsExactly((byte) 2, (byte) 2);
        assertThat(decoded(second, catalog, "protobuf")).isEqualTo(Map.of("count", 5L, "label", "a"));

        EncodeOptions unknown = EncodeOptions.latest().withMessage("shop.Third");
        assertThatThrownBy(() -> catalog.encode("protobuf", "proto-value", unknown, Map.of()))
                .satisfies(e -> assertThat(((BrokerException) e).status()).isEqualTo(Status.INVALID_ARGUMENT))
                .hasMessageContaining("shop.Third");
        EncodeOptions latest = EncodeOptions.latest();
        assertThatThrownBy(() -> catalog.encode("protobuf", "proto-value", latest, Map.of("zip", "1")))
                .hasMessageContaining("zip");
    }

    @Test
    void jsonIsValidatedAgainstTheRegisteredSchema() {
        Map<String, Object> record = Map.of("city", "Shiraz", "count", 3L);
        Encoded encoded = catalog.encode("json", "json-value", EncodeOptions.latest(), record);
        assertThat(encoded.validated()).isTrue();
        assertThat(decoded(encoded, catalog, "json")).isEqualTo(record);

        EncodeOptions latest = EncodeOptions.latest();
        assertThatThrownBy(() -> catalog.encode("json", "json-value", latest, Map.of("city", "x", "count", "many")))
                .satisfies(e -> assertThat(((BrokerException) e).status()).isEqualTo(Status.INVALID_ARGUMENT))
                .hasMessageContaining("count");
        assertThatThrownBy(() -> catalog.encode("json", "json-value", latest, Map.of("count", 1)))
                .hasMessageContaining("city");
        assertThatThrownBy(() -> catalog.encode("json", "json-value", latest, Map.of("city", "x", "zip", 1)))
                .hasMessageContaining("zip");
    }

    @Test
    void encodingNeverWritesToTheRegistry() {
        EncodeOptions latest = EncodeOptions.latest();
        catalog.encode("avro", "avro-value", latest, Map.of("city", "Shiraz"));
        catalog.encode("protobuf", "proto-value", latest, Map.of("city", "Shiraz"));
        catalog.encode("json", "json-value", latest, Map.of("city", "Shiraz"));
        assertThatThrownBy(() -> catalog.encode("avro", "avro-value", latest, Map.of("town", "x")))
                .isInstanceOf(BrokerException.class);
        assertThat(requests)
                .isNotEmpty()
                .allSatisfy(request -> assertThat(request).startsWith("GET "));
    }

    @Test
    void theOptionsKeepTheirParts() {
        EncodeOptions options = EncodeOptions.latest().withVersion(3).withMessage("a.B");
        assertThat(options.version()).hasValue(3);
        assertThat(options.messageName()).isEqualTo(Optional.of("a.B"));
        assertThatThrownBy(() -> EncodeOptions.latest().withVersion(0)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void refusalsNameNoMapKeyAndNoValue() {
        EncodeOptions latest = EncodeOptions.latest();
        Map<String, Object> base = Map.of("n", 1, "amount", new java.math.BigDecimal("1.00"));
        Map<String, Object> avro = new java.util.HashMap<>(base);
        avro.put("tags", Map.of("secretkey", 987654));
        assertThatThrownBy(() -> catalog.encode("avro", "rich-avro-value", latest, avro))
                .isInstanceOf(BrokerException.class)
                .hasMessageContaining("tags")
                .hasMessageNotContaining("secretkey")
                .hasMessageNotContaining("987654");

        EncodeOptions a = EncodeOptions.latest().withMessage("shop.A");
        assertThatThrownBy(() -> catalog.encode(
                        "protobuf", "rich-proto-value", a, Map.of("labels", Map.of("secretkey", 987654))))
                .hasMessageContaining("labels")
                .hasMessageNotContaining("secretkey")
                .hasMessageNotContaining("987654");

        assertThatThrownBy(
                        () -> catalog.encode("json", "json-value", latest, Map.of("city", "x", "count", "SECRETVALUE")))
                .hasMessageContaining("count")
                .hasMessageNotContaining("SECRETVALUE");
        assertThatThrownBy(() ->
                        catalog.encode("json", "json-meta-value", latest, Map.of("meta", Map.of("keyleak", "VAL"))))
                .hasMessageContaining("meta")
                .hasMessageNotContaining("keyleak")
                .hasMessageNotContaining("VAL");
    }

    @Test
    void anAvroDefaultFillsAnAbsentFieldButNotAnExplicitNull() {
        EncodeOptions latest = EncodeOptions.latest();
        java.math.BigDecimal money = new java.math.BigDecimal("12.3");
        Encoded absent = catalog.encode("avro", "rich-avro-value", latest, Map.of("n", 5, "amount", money));
        Map<String, Object> read = asMap(decoded(absent, catalog, "avro"));
        assertThat(read.get("note")).isEqualTo("fallback");
        // The branch of the value's own type wins: an Integer takes int, not long.
        assertThat(read.get("n")).isEqualTo(5);
        assertThat((byte[]) read.get("amount")).isEqualTo(new java.math.BigInteger("1230").toByteArray());

        Map<String, Object> explicit = new java.util.HashMap<>(Map.of("n", 5L, "amount", money));
        explicit.put("note", null);
        Map<String, Object> nulled =
                asMap(decoded(catalog.encode("avro", "rich-avro-value", latest, explicit), catalog, "avro"));
        assertThat(nulled).doesNotContainKey("note");
        assertThat(nulled.get("n")).isEqualTo(5L);
    }

    @Test
    void anAvroDecimalThatWouldLoseDigitsIsRefused() {
        EncodeOptions latest = EncodeOptions.latest();
        assertThatThrownBy(() -> catalog.encode(
                        "avro", "rich-avro-value", latest, Map.of("n", 1, "amount", new java.math.BigDecimal("1.234"))))
                .hasMessageContaining("amount");
        assertThatThrownBy(() -> catalog.encode(
                        "avro",
                        "rich-avro-value",
                        latest,
                        Map.of("n", 1, "amount", new java.math.BigDecimal("12345.6"))))
                .hasMessageContaining("amount");
    }

    @Test
    void aProtobufPackageKeepsQualifiedReferencesAndUnsignedFieldsTakeTheirFullRange() {
        EncodeOptions a = EncodeOptions.latest().withMessage("shop.A");
        Map<String, Object> record = new java.util.LinkedHashMap<>();
        record.put("b", Map.of("v", "1"));
        record.put("c", Map.of("v", "2"));
        record.put("x", "s");
        record.put("u", 4_294_967_295L);
        record.put("w", new java.math.BigInteger("18446744073709551615"));
        record.put("f", 7);
        Encoded encoded = catalog.encode("protobuf", "rich-proto-value", a, record);
        assertThat(encoded.messageName()).contains("shop.A");
        Map<String, Object> read = asMap(decoded(encoded, catalog, "protobuf"));
        assertThat(read.get("b")).isEqualTo(Map.of("v", "1"));
        assertThat(read.get("c")).isEqualTo(Map.of("v", "2"));
        assertThat(read.get("u")).isEqualTo(-1);
        assertThat(read.get("w")).isEqualTo(-1L);

        assertThatThrownBy(() -> catalog.encode("protobuf", "rich-proto-value", a, Map.of("u", 4_294_967_296L)))
                .hasMessageContaining("u");
        assertThatThrownBy(() -> catalog.encode("protobuf", "rich-proto-value", a, Map.of("u", -1)))
                .hasMessageContaining("u");
        assertThatThrownBy(() -> catalog.encode(
                        "protobuf",
                        "rich-proto-value",
                        a,
                        Map.of("w", new java.math.BigInteger("18446744073709551616"))))
                .hasMessageContaining("w");
    }

    @Test
    void twoFieldsOfOneOneofAreRefusedNamingBoth() {
        EncodeOptions a = EncodeOptions.latest().withMessage("shop.A");
        assertThatThrownBy(() -> catalog.encode("protobuf", "rich-proto-value", a, Map.of("x", "s", "y", 4L)))
                .isInstanceOf(BrokerException.class)
                .hasMessageContaining("x")
                .hasMessageContaining("y")
                .hasMessageContaining("oneof");
    }

    @Test
    void aNamedVersionAndAMissingSubjectAlsoWriteNothing() {
        EncodeOptions latest = EncodeOptions.latest();
        catalog.encode("avro", "avro-value", latest.withVersion(1), Map.of("city", "x"));
        assertThatThrownBy(() -> catalog.encode("avro", "nothing-value", latest, Map.of()))
                .isInstanceOf(BrokerException.class);
        assertThatThrownBy(() -> catalog.encode("avro", "avro-value", latest.withVersion(9), Map.of("city", "x")))
                .isInstanceOf(BrokerException.class);
        assertThat(requests)
                .isNotEmpty()
                .allSatisfy(request -> assertThat(request).startsWith("GET "));
    }

    @Test
    void anUndeclaredFieldIsNamedOnlyWhenItLooksLikeAFieldName() {
        EncodeOptions latest = EncodeOptions.latest();
        EncodeOptions a = latest.withMessage("shop.A");
        String[] stray = {"4111-1111-1111-1111", "a@b.com"};
        for (String key : stray) {
            assertThatThrownBy(() -> catalog.encode("avro", "avro-value", latest, Map.of("city", "x", key, 1)))
                    .hasMessageContaining("not in the schema")
                    .hasMessageNotContaining(key);
            assertThatThrownBy(() -> catalog.encode("protobuf", "rich-proto-value", a, Map.of(key, 1)))
                    .hasMessageContaining("not in the schema")
                    .hasMessageNotContaining(key);
            assertThatThrownBy(() -> catalog.encode("json", "json-value", latest, Map.of("city", "x", key, 1)))
                    .hasMessageNotContaining(key);
        }
        assertThatThrownBy(() -> catalog.encode("avro", "avro-value", latest, Map.of("city", "x", "amout", 1)))
                .hasMessageContaining("amout");
        assertThatThrownBy(() -> catalog.encode("protobuf", "rich-proto-value", a, Map.of("amout", 1)))
                .hasMessageContaining("amout");
        assertThatThrownBy(() -> catalog.encode("json", "json-value", latest, Map.of("city", "x", "amout", 1)))
                .hasMessageContaining("amout");
    }
}
