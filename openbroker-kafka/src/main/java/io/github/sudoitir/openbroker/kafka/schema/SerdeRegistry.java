package io.github.sudoitir.openbroker.kafka.schema;

import com.google.protobuf.ByteString;
import com.google.protobuf.Descriptors;
import com.google.protobuf.DynamicMessage;
import com.google.protobuf.InvalidProtocolBufferException;
import io.apicurio.registry.utils.protobuf.schema.FileDescriptorUtils;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericDatumReader;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.io.DecoderFactory;
import org.apache.avro.util.Utf8;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;

/**
 * The serdes an installation runs, by name. Lookup is this map and nothing else: a name is never loaded as a class.
 *
 * <p>A null field is omitted. A schema that imports another file is refused; pass the imported text when a caller has
 * one.
 */
final class SerdeRegistry {

    static final String AVRO = "avro";
    static final String PROTOBUF = "protobuf";
    static final String JSON = "json";

    private static final Pattern PACKAGE = Pattern.compile("^\\s*package\\s+([\\w.]+)\\s*;", Pattern.MULTILINE);
    private static final ObjectMapper JSON_MAPPER = JsonMapper.builder().build();
    private static final System.Logger LOG = System.getLogger(SerdeRegistry.class.getName());

    private SerdeRegistry() {}

    static boolean known(String name) {
        return AVRO.equals(name) || PROTOBUF.equals(name) || JSON.equals(name);
    }

    static SchemaType typeOf(String name) {
        return switch (name) {
            case AVRO -> SchemaType.AVRO;
            case PROTOBUF -> SchemaType.PROTOBUF;
            case JSON -> SchemaType.JSON;
            default -> throw new IllegalArgumentException("No serde named " + name + " is registered.");
        };
    }

    static DecodedRecord decode(
            String serdeName, SchemaType type, int schemaId, String subject, String schema, byte[] payload) {
        String name = serdeName != null ? serdeName : nameOf(type);
        if (!known(name)) {
            return new DecodedRecord.Undecoded(DecodedRecord.SERDE_NOT_REGISTERED);
        }
        try {
            Object record =
                    switch (name) {
                        case AVRO -> avroRead(schema, payload);
                        case PROTOBUF -> protobufRead(schema, payload);
                        case JSON -> jsonRead(payload);
                        default -> throw new IllegalArgumentException(name);
                    };
            return new DecodedRecord.Decoded(type, schemaId, subject, record);
        } catch (Truncated _) {
            return new DecodedRecord.Undecoded(DecodedRecord.TRUNCATED);
        } catch (RuntimeException e) {
            LOG.log(
                    System.Logger.Level.DEBUG,
                    "A serde refused a payload: " + e.getClass().getName());
            return new DecodedRecord.Undecoded(DecodedRecord.SERDE_REFUSED);
        }
    }

    private static String nameOf(SchemaType type) {
        return switch (type) {
            case AVRO -> AVRO;
            case PROTOBUF -> PROTOBUF;
            case JSON -> JSON;
        };
    }

    private static Object avroRead(String schemaText, byte[] payload) {
        Schema schema = new Schema.Parser().parse(schemaText);
        try {
            GenericRecord read = new GenericDatumReader<GenericRecord>(schema)
                    .read(null, DecoderFactory.get().binaryDecoder(payload, null));
            return fromAvro(read);
        } catch (IOException e) {
            throw new IllegalArgumentException("Avro refused the payload", e);
        }
    }

    private static Object fromAvro(Object value) {
        if (value instanceof Utf8 utf8) {
            return utf8.toString();
        }
        if (value instanceof GenericRecord record) {
            Map<String, Object> out = new LinkedHashMap<>();
            for (Schema.Field field : record.getSchema().getFields()) {
                Object fieldValue = record.get(field.name());
                if (fieldValue != null) {
                    out.put(field.name(), fromAvro(fieldValue));
                }
            }
            return out;
        }
        if (value instanceof Collection<?> list) {
            return list.stream().map(SerdeRegistry::fromAvro).toList();
        }
        if (value instanceof Map<?, ?> map) {
            Map<String, Object> out = new LinkedHashMap<>();
            map.forEach((key, item) -> out.put(String.valueOf(fromAvro(key)), fromAvro(item)));
            return out;
        }
        if (value instanceof ByteBuffer buffer) {
            ByteBuffer view = buffer.asReadOnlyBuffer();
            byte[] bytes = new byte[view.remaining()];
            view.get(bytes);
            return bytes;
        }
        if (value instanceof GenericData.Fixed fixed) {
            return fixed.bytes().clone();
        }
        return value;
    }

    private static Object protobufRead(String schema, byte[] payload) {
        IndexList indexes = readIndexes(payload);
        Descriptors.Descriptor descriptor = descriptor(schema, indexes.values());
        try {
            byte[] body = new byte[payload.length - indexes.offset()];
            System.arraycopy(payload, indexes.offset(), body, 0, body.length);
            return fromProto(DynamicMessage.parseFrom(descriptor, body));
        } catch (InvalidProtocolBufferException e) {
            throw new IllegalArgumentException("Protobuf refused the payload", e);
        }
    }

    private static Object fromProto(Object value) {
        if (value instanceof DynamicMessage message) {
            return fromMessage(message);
        }
        if (value instanceof Descriptors.EnumValueDescriptor descriptor) {
            return descriptor.getName();
        }
        if (value instanceof ByteString bytes) {
            return bytes.toByteArray();
        }
        return value;
    }

    private static Map<String, Object> fromMessage(DynamicMessage message) {
        Map<String, Object> out = new LinkedHashMap<>();
        for (Descriptors.FieldDescriptor field : message.getDescriptorForType().getFields()) {
            Object fieldValue = fieldValue(message, field);
            if (fieldValue != null) {
                out.put(field.getName(), fieldValue);
            }
        }
        return out;
    }

    private static Object fieldValue(DynamicMessage message, Descriptors.FieldDescriptor field) {
        if (!field.isRepeated()) {
            return message.hasField(field) ? fromProto(message.getField(field)) : null;
        }
        int count = message.getRepeatedFieldCount(field);
        if (count == 0) {
            return null;
        }
        List<Object> items = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            items.add(fromProto(message.getRepeatedField(field, i)));
        }
        return items;
    }

    /** The file a registered Protobuf schema describes. Imports are not resolved. */
    static Descriptors.FileDescriptor protoFile(String schema) {
        try {
            return FileDescriptorUtils.protoFileToFileDescriptor(
                    withoutPackage(schema), "record.proto", Optional.empty());
        } catch (Descriptors.DescriptorValidationException e) {
            throw new IllegalArgumentException("The protobuf schema was refused", e);
        }
    }

    /**
     * The converter reads one file and cannot place a package's directory, so a package declaration is removed
     * before it reads. {@link #protoPackage} keeps the name for full names.
     */
    private static String withoutPackage(String schema) {
        return PACKAGE.matcher(schema).replaceFirst("");
    }

    /** The package a Protobuf schema declares, or an empty string. */
    static String protoPackage(String schema) {
        Matcher declared = PACKAGE.matcher(schema);
        return declared.find() ? declared.group(1) : "";
    }

    /** A record as the JSON payload a JSON Schema subject carries. */
    static byte[] jsonBytes(Map<String, ?> record) {
        return JSON_MAPPER.writeValueAsBytes(normalize(record));
    }

    private static Descriptors.Descriptor descriptor(String schema, List<Integer> indexes) {
        Descriptors.FileDescriptor file = protoFile(schema);
        if (indexes.isEmpty()
                || indexes.get(0) < 0
                || indexes.get(0) >= file.getMessageTypes().size()) {
            throw new IllegalArgumentException("The payload names no message in the schema.");
        }
        Descriptors.Descriptor message = file.getMessageTypes().get(indexes.get(0));
        for (int i = 1; i < indexes.size(); i++) {
            if (indexes.get(i) < 0 || indexes.get(i) >= message.getNestedTypes().size()) {
                throw new IllegalArgumentException("The payload names no message in the schema.");
            }
            message = message.getNestedTypes().get(indexes.get(i));
        }
        return message;
    }

    /** A leading 0 is the Confluent shorthand for message index 0. Otherwise a zigzag count, then that many indexes. */
    static byte[] indexes(List<Integer> indexes) {
        if (indexes.size() == 1 && indexes.get(0) == 0) {
            return new byte[] {0};
        }
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        writeZigzag(indexes.size(), out);
        indexes.forEach(index -> writeZigzag(index, out));
        return out.toByteArray();
    }

    private static IndexList readIndexes(byte[] payload) {
        if (payload.length == 0) {
            throw new Truncated();
        }
        IntReader reader = new IntReader(payload);
        int count = reader.zigzag();
        if (count == 0) {
            return new IndexList(List.of(0), reader.offset());
        }
        if (count < 0) {
            throw new IllegalArgumentException("A message index count is negative.");
        }
        // Each index is at least one byte. A count past the bytes left cannot be a real list, and allocating it
        // would let a short payload demand a huge array. An incomplete varint is truncated; this overrun is refused.
        int remaining = payload.length - reader.offset();
        if (count > remaining) {
            throw new IllegalArgumentException("A message index count does not fit the payload.");
        }
        List<Integer> indexes = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            indexes.add(reader.zigzag());
        }
        return new IndexList(indexes, reader.offset());
    }

    private static void writeZigzag(int value, ByteArrayOutputStream out) {
        int zig = (value << 1) ^ (value >> 31);
        while ((zig & ~0x7f) != 0) {
            out.write((zig & 0x7f) | 0x80);
            zig >>>= 7;
        }
        out.write(zig);
    }

    private static Object jsonRead(byte[] payload) {
        try {
            return normalize(JSON_MAPPER.readValue(payload, Object.class));
        } catch (JacksonException e) {
            throw new IllegalArgumentException("JSON refused the payload", e);
        }
    }

    private static Object normalize(Object value) {
        if (value instanceof Number number && integral(number)) {
            return number.longValue();
        }
        if (value instanceof Number number) {
            return number.doubleValue();
        }
        if (value instanceof Map<?, ?> map) {
            Map<String, Object> out = new LinkedHashMap<>();
            map.forEach((key, item) -> out.put(String.valueOf(key), normalize(item)));
            return out;
        }
        if (value instanceof List<?> list) {
            return list.stream().map(SerdeRegistry::normalize).toList();
        }
        return value;
    }

    private static boolean integral(Number number) {
        return number instanceof Byte || number instanceof Short || number instanceof Integer || number instanceof Long;
    }

    @SuppressWarnings("unchecked")
    private static Map<String, ?> cast(Object value) {
        return (Map<String, ?>) value;
    }

    private static final class Truncated extends RuntimeException {}

    private record IndexList(List<Integer> values, int offset) {}

    private static final class IntReader {

        private final byte[] bytes;
        private int offset;

        private IntReader(byte[] bytes) {
            this.bytes = bytes;
        }

        private int zigzag() {
            int raw = varint();
            return (raw >>> 1) ^ -(raw & 1);
        }

        private int varint() {
            int value = 0;
            int shift = 0;
            while (true) {
                if (offset >= bytes.length) {
                    throw new Truncated();
                }
                int b = bytes[offset++] & 0xff;
                value |= (b & 0x7f) << shift;
                if ((b & 0x80) == 0) {
                    return value;
                }
                shift += 7;
                if (shift > 28) {
                    throw new IllegalArgumentException("A varint does not fit an int.");
                }
            }
        }

        private int offset() {
            return offset;
        }
    }
}
