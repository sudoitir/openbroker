package io.github.sudoitir.openbroker.artemis;

import io.github.sudoitir.openbroker.BrokerException;
import io.github.sudoitir.openbroker.ErrorReasons;
import io.github.sudoitir.openbroker.NodeId;
import io.github.sudoitir.openbroker.artemis.internal.Errors;
import java.util.ArrayList;
import java.util.List;
import java.util.function.BiFunction;
import java.util.function.Function;
import org.jspecify.annotations.Nullable;
import tools.jackson.databind.JsonNode;

/**
 * Artemis' {@code listX} management operations and batched MBean reads.
 *
 * <p>The list operations behind every listing. Each {@code listX(String,int,int)} returns a JSON-encoded
 * {@code {"data":[…],"count":N}} string, and every scalar in a row is a quoted string.
 */
public final class ArtemisLists {

    /**
     * The filter that matches every row. An empty string means the same on current brokers, but older
     * ones (2.33.0 among them) parse the options as JSON and fail on it.
     */
    public static final String ALL = "{\"field\":\"\",\"operation\":\"\",\"value\":\"\"}";

    /**
     * The page and page size that read every row: the first page of an unbounded one. A page and size of
     * -1 mean the same on current brokers, but older ones (2.33.0 among them) answer them with no rows.
     */
    public static final int FIRST_PAGE = 1;

    public static final int EVERY_ROW = Integer.MAX_VALUE;

    /** How many MBeans one {@link #readAll} request reads. */
    public static final int BATCH = 200;

    private ArtemisLists() {}

    /** One page of one op on one node. */
    public record Page(@Nullable JsonNode data, long count) {}

    public static Page fetch(ArtemisJolokia client, String op, String options, int page, int size) {
        JsonNode env = client.execOnBrokerParsed(op + "(java.lang.String,int,int)", options, page, size);
        JsonNode data = env == null ? null : env.get("data");
        int fallback = data != null && data.isArray() ? data.size() : 0;
        long count = env == null ? 0L : env.path("count").asLong(fallback);
        return new Page(data, count);
    }

    /**
     * Reads every named MBean in full, in batches of {@link #BATCH}, each request with its own permit.
     * An MBean that disappeared between a search and this read contributes nothing.
     *
     * @throws BrokerException when the broker refuses to read one, or fails to: a list without it would look whole
     */
    public static <T> List<T> readAll(ArtemisJolokia client, List<String> objectNames, Function<JsonNode, T> parse) {
        return readAll(client, objectNames, parse, (_, refused) -> {
            throw refused;
        });
    }

    /**
     * Reads every named MBean as {@link #readAll(ArtemisJolokia, List, Function)} does, and has {@code unread} say what
     * stands for one that the broker refuses to read or fails to.
     */
    public static <T> List<T> readAll(
            ArtemisJolokia client,
            List<String> objectNames,
            Function<JsonNode, T> parse,
            BiFunction<String, BrokerException, T> unread) {
        if (objectNames.isEmpty()) {
            return List.of();
        }
        List<T> out = new ArrayList<>();
        for (int from = 0; from < objectNames.size(); from += BATCH) {
            List<String> chunk = objectNames.subList(from, Math.min(objectNames.size(), from + BATCH));
            List<JolokiaResponse> answers =
                    client.batch(chunk.stream().map(JolokiaRequest::readAll).toList());
            if (answers.size() != chunk.size()) {
                throw Errors.badResponse(client.node(), "The broker did not answer for each of the MBeans.", null);
            }
            for (int i = 0; i < chunk.size(); i++) {
                String name = chunk.get(i);
                JolokiaResponse answer = answers.get(i);
                if (answer.ok()) {
                    out.add(parse.apply(attributes(client.node(), name, answer)));
                    continue;
                }
                BrokerException refused = Errors.refusal(client.node(), answer, "Reading " + name);
                if (!ErrorReasons.RESOURCE_GONE.equals(refused.reason())) {
                    out.add(unread.apply(name, refused));
                }
            }
        }
        return List.copyOf(out);
    }

    private static JsonNode attributes(NodeId node, String objectName, JolokiaResponse answer) {
        JsonNode value = answer.value();
        if (value == null || !value.isObject()) {
            throw Errors.badResponse(node, "The broker did not return the attributes of " + objectName + ".", null);
        }
        return value;
    }

    public static long num(@Nullable JsonNode row, String field) {
        JsonNode v = row == null ? null : row.get(field);
        if (v == null || v.isNull()) {
            return 0L;
        }
        if (v.isNumber()) {
            return v.asLong();
        }
        try {
            return Long.parseLong(v.asString().trim());
        } catch (NumberFormatException e) {
            return 0L;
        }
    }

    public static boolean flag(@Nullable JsonNode row, String field) {
        JsonNode v = row == null ? null : row.get(field);
        return v != null && !v.isNull() && (v.isBoolean() ? v.asBoolean() : Boolean.parseBoolean(v.asString()));
    }

    public static @Nullable String str(@Nullable JsonNode row, String field) {
        JsonNode v = row == null ? null : row.get(field);
        return v == null || v.isNull() ? null : v.asString();
    }
}
