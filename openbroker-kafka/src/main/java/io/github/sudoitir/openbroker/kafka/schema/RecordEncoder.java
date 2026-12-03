package io.github.sudoitir.openbroker.kafka.schema;

import com.google.protobuf.ByteString;
import com.google.protobuf.Descriptors;
import com.google.protobuf.DynamicMessage;
import com.networknt.schema.Error;
import com.networknt.schema.InputFormat;
import com.networknt.schema.Schema;
import com.networknt.schema.SchemaRegistry;
import com.networknt.schema.SpecificationVersion;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.math.RoundingMode;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.regex.Pattern;
import org.apache.avro.LogicalTypes;
import org.apache.avro.Schema.Field;
import org.apache.avro.Schema.Type;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericDatumWriter;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.io.EncoderFactory;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;

/**
 * Writes a record with a schema the registry already holds. The schema is the authority: a field it does not have, a
 * required field the record lacks, or a value of another type is refused with the path of the field. Nothing here talks
 * to a registry.
 */
final class RecordEncoder {

    private static final SchemaRegistry JSON_SCHEMAS =
            SchemaRegistry.withDefaultDialect(SpecificationVersion.DRAFT_2020_12);
    private static final int MAX_REPORTED = 5;
    private static final Pattern IDENTIFIER = Pattern.compile("[A-Za-z_][A-Za-z0-9_]{0,63}");
    private static final ObjectMapper JSON_READER = JsonMapper.builder().build();

    private RecordEncoder() {}

    /** The framed bytes and what was written. */
    record Framed(byte[] bytes, boolean validated, Optional<String> messageName) {}

    /**
     * Frame a record: the magic byte, the schema id, and the payload the schema's type writes.
     *
     * @throws IllegalArgumentException with the field's path when the record does not fit the schema
     */
    static Framed frame(
            SchemaType type, int schemaId, String schema, Map<String, ?> record, Optional<String> messageName) {
        byte[] payload;
        Optional<String> written = Optional.empty();
        switch (type) {
            case AVRO -> payload = avro(schema, record);
            case PROTOBUF -> {
                ProtoTarget target = target(schema, messageName);
                payload = protobuf(target, record);
                written = Optional.of(target.fullName());
            }
            case JSON -> payload = json(schema, record);
            default -> throw new IllegalArgumentException("No writer for " + type);
        }
        ByteBuffer framed = ByteBuffer.allocate(5 + payload.length);
        framed.put((byte) 0);
        framed.putInt(schemaId);
        framed.put(payload);
        return new Framed(framed.array(), true, written);
    }

    // ---- Avro ----

    private static byte[] avro(String schemaText, Map<String, ?> record) {
        org.apache.avro.Schema schema;
        try {
            schema = new org.apache.avro.Schema.Parser().parse(schemaText);
        } catch (RuntimeException e) {
            throw new IllegalArgumentException("The registered Avro schema could not be parsed.", e);
        }
        if (schema.getType() != Type.RECORD) {
            throw new IllegalArgumentException("The registered schema is not a record, so a record cannot be written.");
        }
        Object written = avroValue(schema, record, "");
        try {
            ByteArrayOutputStream out = new ByteArrayOutputStream();
            var encoder = EncoderFactory.get().binaryEncoder(out, null);
            new GenericDatumWriter<Object>(schema).write(written, encoder);
            encoder.flush();
            return out.toByteArray();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static Object avroValue(org.apache.avro.Schema schema, Object value, String path) {
        return switch (schema.getType()) {
            case UNION -> avroUnion(schema, value, path);
            case NULL -> {
                if (value != null) {
                    throw misfit(path, "must be null");
                }
                yield null;
            }
            case RECORD -> avroRecord(schema, map(value, path), path);
            case ARRAY -> {
                List<Object> items = new ArrayList<>();
                int index = 0;
                for (Object item : list(value, path)) {
                    items.add(avroValue(schema.getElementType(), item, path + "[" + index++ + "]"));
                }
                yield items;
            }
            case MAP -> {
                Map<String, Object> entries = new LinkedHashMap<>();
                for (Map.Entry<?, ?> entry : map(value, path).entrySet()) {
                    String key = String.valueOf(entry.getKey());
                    entries.put(key, avroValue(schema.getValueType(), entry.getValue(), path + "[]"));
                }
                yield entries;
            }
            case ENUM -> {
                if (!(value instanceof CharSequence name) || !schema.hasEnumSymbol(name.toString())) {
                    throw misfit(path, "must be one of " + schema.getEnumSymbols());
                }
                yield new GenericData.EnumSymbol(schema, name.toString());
            }
            case FIXED -> {
                byte[] bytes = decimal(schema, value, path).orElseGet(() -> bytes(value, path));
                if (bytes.length != schema.getFixedSize()) {
                    throw misfit(path, "must be " + schema.getFixedSize() + " bytes");
                }
                yield new GenericData.Fixed(schema, bytes);
            }
            case BYTES -> ByteBuffer.wrap(decimal(schema, value, path).orElseGet(() -> bytes(value, path)));
            case STRING -> {
                if (!(value instanceof CharSequence text)) {
                    throw misfit(path, "must be a string");
                }
                yield text.toString();
            }
            case BOOLEAN -> {
                if (!(value instanceof Boolean flag)) {
                    throw misfit(path, "must be a boolean");
                }
                yield flag;
            }
            case INT -> Math.toIntExact(integral(value, path, Integer.MIN_VALUE, Integer.MAX_VALUE));
            case LONG -> integral(value, path, Long.MIN_VALUE, Long.MAX_VALUE);
            case FLOAT -> (float) floating(value, path, true);
            case DOUBLE -> floating(value, path, false);
        };
    }

    private static Object avroUnion(org.apache.avro.Schema union, Object value, String path) {
        List<org.apache.avro.Schema> branches = union.getTypes();
        if (value == null) {
            if (branches.stream().anyMatch(branch -> branch.getType() == Type.NULL)) {
                return null;
            }
            throw misfit(path, "is required");
        }
        List<org.apache.avro.Schema> candidates = branches.stream()
                .filter(branch -> branch.getType() != Type.NULL)
                .toList();
        // A branch of the value's own type wins over one it merely converts to.
        for (org.apache.avro.Schema branch : candidates) {
            if (sameType(branch.getType(), value)) {
                try {
                    return avroValue(branch, value, path);
                } catch (IllegalArgumentException _) {
                    // Another branch of the same kind may fit.
                }
            }
        }
        for (org.apache.avro.Schema branch : candidates) {
            try {
                return avroValue(branch, value, path);
            } catch (IllegalArgumentException e) {
                if (candidates.size() == 1) {
                    throw e;
                }
            }
        }
        throw misfit(path, "fits none of the types the schema allows here");
    }

    private static boolean sameType(Type type, Object value) {
        return switch (type) {
            case STRING -> value instanceof CharSequence;
            case BOOLEAN -> value instanceof Boolean;
            case INT -> value instanceof Integer;
            case LONG -> value instanceof Long;
            case FLOAT -> value instanceof Float;
            case DOUBLE -> value instanceof Double;
            case BYTES, FIXED -> value instanceof byte[] || value instanceof BigDecimal;
            case RECORD, MAP -> value instanceof Map;
            case ARRAY -> value instanceof Collection;
            default -> false;
        };
    }

    private static GenericRecord avroRecord(org.apache.avro.Schema schema, Map<?, ?> record, String path) {
        for (Object key : record.keySet()) {
            if (schema.getField(String.valueOf(key)) == null) {
                throw misfit(join(path, shown(String.valueOf(key))), "is not in the schema");
            }
        }
        GenericRecord written = new GenericData.Record(schema);
        for (Field field : schema.getFields()) {
            String at = join(path, field.name());
            Object value = record.get(field.name());
            if (!record.containsKey(field.name()) && field.hasDefaultValue()) {
                written.put(field.name(), GenericData.get().getDefaultValue(field));
            } else if (value == null && !acceptsNull(field.schema())) {
                throw misfit(at, "is required");
            } else {
                written.put(field.name(), avroValue(field.schema(), value, at));
            }
        }
        return written;
    }

    private static boolean acceptsNull(org.apache.avro.Schema schema) {
        return schema.getType() == Type.NULL
                || schema.getType() == Type.UNION
                        && schema.getTypes().stream().anyMatch(branch -> branch.getType() == Type.NULL);
    }

    // ---- Protobuf ----

    private record ProtoTarget(Descriptors.Descriptor message, String fullName, List<Integer> indexes) {}

    private static ProtoTarget target(String schema, Optional<String> named) {
        Descriptors.FileDescriptor file;
        try {
            file = SerdeRegistry.protoFile(schema);
        } catch (RuntimeException e) {
            throw new IllegalArgumentException("The registered Protobuf schema could not be read.", e);
        }
        List<Descriptors.Descriptor> top = file.getMessageTypes();
        if (top.isEmpty()) {
            throw new IllegalArgumentException("The registered Protobuf schema has no message.");
        }
        if (named.isEmpty()) {
            return new ProtoTarget(top.get(0), top.get(0).getFullName(), List.of(0));
        }
        for (int i = 0; i < top.size(); i++) {
            Optional<ProtoTarget> found = find(top.get(i), named.get(), List.of(i));
            if (found.isPresent()) {
                return found.get();
            }
        }
        throw new IllegalArgumentException("The registered Protobuf schema has no message named " + named.get() + ".");
    }

    private static Optional<ProtoTarget> find(Descriptors.Descriptor message, String name, List<Integer> path) {
        if (message.getFullName().equals(name)) {
            return Optional.of(new ProtoTarget(message, message.getFullName(), path));
        }
        List<Descriptors.Descriptor> nested = message.getNestedTypes();
        for (int i = 0; i < nested.size(); i++) {
            List<Integer> deeper = new ArrayList<>(path);
            deeper.add(i);
            Optional<ProtoTarget> found = find(nested.get(i), name, deeper);
            if (found.isPresent()) {
                return found;
            }
        }
        return Optional.empty();
    }

    private static byte[] protobuf(ProtoTarget target, Map<String, ?> record) {
        DynamicMessage message = protoMessage(target.message(), record, "");
        byte[] indexes = SerdeRegistry.indexes(target.indexes());
        byte[] body = message.toByteArray();
        byte[] out = new byte[indexes.length + body.length];
        System.arraycopy(indexes, 0, out, 0, indexes.length);
        System.arraycopy(body, 0, out, indexes.length, body.length);
        return out;
    }

    private static DynamicMessage protoMessage(Descriptors.Descriptor descriptor, Map<?, ?> record, String path) {
        DynamicMessage.Builder builder = DynamicMessage.newBuilder(descriptor);
        Map<Descriptors.OneofDescriptor, String> chosen = new HashMap<>();
        for (Map.Entry<?, ?> entry : record.entrySet()) {
            String name = String.valueOf(entry.getKey());
            String at = join(path, name);
            Descriptors.FieldDescriptor field = descriptor.findFieldByName(name);
            if (field == null) {
                throw misfit(join(path, shown(name)), "is not in the schema");
            }
            Object value = entry.getValue();
            if (value == null) {
                continue;
            }
            Descriptors.OneofDescriptor oneof = field.getContainingOneof();
            if (oneof != null && !oneof.isSynthetic()) {
                String other = chosen.put(oneof, at);
                if (other != null) {
                    throw new IllegalArgumentException(
                            "The fields " + other + " and " + at + " are in the same oneof; set only one.");
                }
            }
            if (field.isMapField()) {
                protoMapField(builder, field, value, at);
            } else if (field.isRepeated()) {
                int index = 0;
                for (Object item : list(value, at)) {
                    builder.addRepeatedField(field, protoValue(field, item, at + "[" + index++ + "]"));
                }
            } else {
                builder.setField(field, protoValue(field, value, at));
            }
        }
        DynamicMessage message = builder.buildPartial();
        List<String> missing = message.findInitializationErrors();
        if (!missing.isEmpty()) {
            throw misfit(join(path, missing.get(0)), "is required");
        }
        return message;
    }

    private static void protoMapField(
            DynamicMessage.Builder builder, Descriptors.FieldDescriptor field, Object value, String path) {
        Descriptors.Descriptor entryType = field.getMessageType();
        Descriptors.FieldDescriptor keyField = entryType.findFieldByName("key");
        Descriptors.FieldDescriptor valueField = entryType.findFieldByName("value");
        for (Map.Entry<?, ?> entry : map(value, path).entrySet()) {
            String at = path + "[]";
            DynamicMessage.Builder pair = DynamicMessage.newBuilder(entryType);
            pair.setField(keyField, protoKey(keyField, entry.getKey(), at));
            if (entry.getValue() != null) {
                pair.setField(valueField, protoValue(valueField, entry.getValue(), at));
            }
            builder.addRepeatedField(field, pair.build());
        }
    }

    private static Object protoKey(Descriptors.FieldDescriptor key, Object value, String path) {
        if (value instanceof String text && key.getJavaType() != Descriptors.FieldDescriptor.JavaType.STRING) {
            try {
                return switch (key.getJavaType()) {
                    case INT -> Integer.parseInt(text);
                    case LONG -> Long.parseLong(text);
                    case BOOLEAN -> Boolean.parseBoolean(text);
                    default -> throw misfit(path, "has a key of the wrong type");
                };
            } catch (NumberFormatException _) {
                throw misfit(path, "has a key of the wrong type");
            }
        }
        return protoValue(key, value, path);
    }

    private static Object protoValue(Descriptors.FieldDescriptor field, Object value, String path) {
        return switch (field.getJavaType()) {
            case LONG ->
                isUnsigned(field) ? unsigned(value, path, 64) : integral(value, path, Long.MIN_VALUE, Long.MAX_VALUE);
            case INT ->
                isUnsigned(field)
                        ? unsigned(value, path, 32)
                        : Math.toIntExact(integral(value, path, Integer.MIN_VALUE, Integer.MAX_VALUE));
            case DOUBLE -> floating(value, path, false);
            case FLOAT -> (float) floating(value, path, true);
            case BOOLEAN -> {
                if (!(value instanceof Boolean flag)) {
                    throw misfit(path, "must be a boolean");
                }
                yield flag;
            }
            case STRING -> {
                if (!(value instanceof CharSequence text)) {
                    throw misfit(path, "must be a string");
                }
                yield text.toString();
            }
            case BYTE_STRING -> ByteString.copyFrom(bytes(value, path));
            case ENUM -> {
                Descriptors.EnumValueDescriptor constant = value instanceof CharSequence name
                        ? field.getEnumType().findValueByName(name.toString())
                        : value instanceof Integer number ? field.getEnumType().findValueByNumber(number) : null;
                if (constant == null) {
                    throw misfit(
                            path, "is not a value of " + field.getEnumType().getFullName());
                }
                yield constant;
            }
            case MESSAGE -> protoMessage(field.getMessageType(), map(value, path), path);
        };
    }

    private static boolean isUnsigned(Descriptors.FieldDescriptor field) {
        return switch (field.getType()) {
            case UINT32, FIXED32, UINT64, FIXED64 -> true;
            default -> false;
        };
    }

    // ---- JSON Schema ----

    private static byte[] json(String schemaText, Map<String, ?> record) {
        Schema schema;
        Set<String> declared = new HashSet<>();
        try {
            schema = JSON_SCHEMAS.getSchema(schemaText);
            declared(JSON_READER.readTree(schemaText), declared);
        } catch (RuntimeException e) {
            throw new IllegalArgumentException("The registered JSON schema could not be read.", e);
        }
        byte[] payload = SerdeRegistry.jsonBytes(record);
        List<Error> errors = schema.validate(new String(payload, StandardCharsets.UTF_8), InputFormat.JSON);
        if (!errors.isEmpty()) {
            List<String> reported = new ArrayList<>();
            for (Error error : errors.stream().limit(MAX_REPORTED).toList()) {
                reported.add(describe(error, declared));
            }
            throw new IllegalArgumentException("The record does not fit the schema: " + String.join("; ", reported));
        }
        return payload;
    }

    /**
     * What a validation error says, built from its keyword and where it is. The validator's own message quotes the
     * offending value, so it is never passed on, and a path segment the schema does not declare is a key of the
     * data, so it is shown as [].
     */
    private static String describe(Error error, Set<String> declared) {
        StringBuilder path = new StringBuilder();
        for (String segment : error.getInstanceLocation().toString().split("/")) {
            if (!segment.isEmpty()) {
                path.append(path.isEmpty() ? "" : ".").append(declared.contains(segment) ? segment : "[]");
            }
        }
        String property = error.getProperty();
        if (property != null) {
            boolean named =
                    declared.contains(property) || IDENTIFIER.matcher(property).matches();
            path.append(path.isEmpty() ? "" : ".").append(named ? property : "[]");
        }
        String keyword = String.valueOf(error.getKeyword());
        String problem =
                switch (keyword) {
                    case "required" -> "is required";
                    case "additionalProperties", "unevaluatedProperties", "propertyNames" -> "is not in the schema";
                    case "type" -> "has the wrong type";
                    case "enum", "const" -> "is not an allowed value";
                    default -> "violates the schema's " + keyword + " rule";
                };
        return path.isEmpty() ? "the record " + problem : "the field " + path + " " + problem;
    }

    private static void declared(JsonNode node, Set<String> out) {
        if (node.isObject()) {
            JsonNode properties = node.get("properties");
            if (properties != null && properties.isObject()) {
                out.addAll(properties.propertyNames());
            }
            JsonNode required = node.get("required");
            if (required != null && required.isArray()) {
                required.forEach(name -> out.add(name.asString()));
            }
        }
        node.forEach(child -> declared(child, out));
    }

    // ---- Shared ----

    private static Map<?, ?> map(Object value, String path) {
        if (value instanceof Map<?, ?> map) {
            return map;
        }
        throw misfit(path, "must be an object");
    }

    private static Collection<?> list(Object value, String path) {
        if (value instanceof Collection<?> items) {
            return items;
        }
        throw misfit(path, "must be a list");
    }

    private static byte[] bytes(Object value, String path) {
        if (value instanceof byte[] raw) {
            return raw.clone();
        }
        if (value instanceof CharSequence text) {
            try {
                return Base64.getDecoder().decode(text.toString());
            } catch (IllegalArgumentException _) {
                throw misfit(path, "must be bytes or base64 text");
            }
        }
        throw misfit(path, "must be bytes or base64 text");
    }

    /** A whole number that fits the range. A fraction, or a number past the range, is refused rather than cut. */
    private static long integral(Object value, String path, long min, long max) {
        return integral(value, path, BigInteger.valueOf(min), BigInteger.valueOf(max))
                .longValue();
    }

    private static BigInteger integral(Object value, String path, BigInteger min, BigInteger max) {
        BigInteger number = wholeNumber(value);
        if (number != null && number.compareTo(min) >= 0 && number.compareTo(max) <= 0) {
            return number;
        }
        throw misfit(path, "must be a whole number within " + min + " and " + max);
    }

    private static BigInteger wholeNumber(Object value) {
        try {
            if (value instanceof Byte || value instanceof Short || value instanceof Integer || value instanceof Long) {
                return BigInteger.valueOf(((Number) value).longValue());
            }
            if (value instanceof BigInteger big) {
                return big;
            }
            if (value instanceof BigDecimal decimal) {
                return decimal.toBigIntegerExact();
            }
            if ((value instanceof Double || value instanceof Float)
                    && Double.isFinite(((Number) value).doubleValue())) {
                return new BigDecimal(((Number) value).doubleValue()).toBigIntegerExact();
            }
            return null;
        } catch (ArithmeticException _) {
            return null;
        }
    }

    /** An unsigned field holds its top half as negative numbers, the way protobuf-java stores it. */
    private static Object unsigned(Object value, String path, int bits) {
        BigInteger max = BigInteger.ONE.shiftLeft(bits).subtract(BigInteger.ONE);
        BigInteger number = integral(value, path, BigInteger.ZERO, max);
        return bits == 32 ? (Object) number.intValue() : (Object) number.longValue();
    }

    private static Optional<byte[]> decimal(org.apache.avro.Schema schema, Object value, String path) {
        if (!(schema.getLogicalType() instanceof LogicalTypes.Decimal type) || !(value instanceof BigDecimal number)) {
            return Optional.empty();
        }
        BigDecimal scaled;
        try {
            scaled = number.setScale(type.getScale(), RoundingMode.UNNECESSARY);
        } catch (ArithmeticException _) {
            throw misfit(path, "has more decimal places than the scale " + type.getScale() + " allows");
        }
        if (scaled.precision() > type.getPrecision()) {
            throw misfit(path, "has more digits than the precision " + type.getPrecision() + " allows");
        }
        byte[] unscaled = scaled.unscaledValue().toByteArray();
        if (schema.getType() == Type.BYTES) {
            return Optional.of(unscaled);
        }
        int size = schema.getFixedSize();
        if (unscaled.length > size) {
            throw misfit(path, "does not fit " + size + " bytes");
        }
        byte[] padded = new byte[size];
        Arrays.fill(padded, (byte) (scaled.signum() < 0 ? -1 : 0));
        System.arraycopy(unscaled, 0, padded, size - unscaled.length, unscaled.length);
        return Optional.of(padded);
    }

    /** A number the type holds exactly: widening from an integer only when no digit is lost. */
    private static double floating(Object value, String path, boolean single) {
        if (value instanceof Float || value instanceof Double) {
            double number = ((Number) value).doubleValue();
            if (!single || value instanceof Float || (float) number == number || Double.isNaN(number)) {
                return number;
            }
        } else if (value instanceof Byte
                || value instanceof Short
                || value instanceof Integer
                || value instanceof Long) {
            long number = ((Number) value).longValue();
            boolean exact = single ? (long) (float) number == number : (long) (double) number == number;
            if (exact) {
                return number;
            }
        }
        throw misfit(path, "must be a number the type holds exactly");
    }

    /** A name the record chose is echoed only when it reads as a field name, so a stray value never lands in a message. */
    private static String shown(String name) {
        return IDENTIFIER.matcher(name).matches() ? name : "[]";
    }

    private static String join(String path, String name) {
        if (path.isEmpty()) {
            return name;
        }
        return name.isEmpty() ? path : path + "." + name;
    }

    private static IllegalArgumentException misfit(String path, String problem) {
        return new IllegalArgumentException(
                path.isEmpty() ? "The record " + problem + "." : "The field " + path + " " + problem + ".");
    }
}
