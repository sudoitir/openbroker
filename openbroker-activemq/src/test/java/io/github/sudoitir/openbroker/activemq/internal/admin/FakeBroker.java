package io.github.sudoitir.openbroker.activemq.internal.admin;

import io.github.sudoitir.openbroker.activemq.internal.jolokia.FixtureServer;
import io.github.sudoitir.openbroker.activemq.internal.jolokia.MBeans;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/**
 * A Jolokia agent over a few MBeans held in memory, with the answers the real 6.4.0 broker gave when it was
 * probed: a read of a missing MBean is a 404 in the body, an exec runs the operation registered for it, and a
 * search matches the key properties of its pattern.
 */
final class FakeBroker {

    static final String BROKER = "org.apache.activemq:type=Broker,brokerName=localhost";

    /** An operation the broker refuses, as Jolokia reports it: status 500 with the exception's class. */
    static final class Refusal extends RuntimeException {
        private final String type;

        Refusal(String type, String message) {
            super(message);
            this.type = type;
        }
    }

    private static final JsonMapper JSON = JsonMapper.builder().build();

    private final Map<String, Map<String, Object>> mbeans = new LinkedHashMap<>();
    private final Map<String, Function<JsonNode, Object>> operations = new HashMap<>();
    private boolean strictAttributes;
    private final List<String> calls = Collections.synchronizedList(new ArrayList<>());

    FakeBroker(boolean slave) {
        Map<String, Object> broker = new LinkedHashMap<>();
        broker.put("Slave", slave);
        broker.put("BrokerName", "localhost");
        broker.put("BrokerVersion", "6.4.0");
        broker.put("BrokerId", "ID:fake-1");
        broker.put("TotalConnectionsCount", 4);
        broker.put("UptimeMillis", 405588);
        broker.put("MemoryLimit", 1_000_000L);
        broker.put("MemoryPercentUsage", 42);
        broker.put("StoreLimit", 2_000_000L);
        broker.put("StorePercentUsage", 91);
        broker.put("TempLimit", 0L);
        broker.put("TempPercentUsage", 0);
        broker.put("Persistent", true);
        broker.put(
                "TransportConnectors",
                Map.of(
                        "openwire", "tcp://fake:61616?maximumConnections=1000",
                        "ssl", "ssl://fake:61617?transport.trustStorePassword=hunter2"));
        broker.put("Queues", List.of());
        broker.put("Topics", List.of());
        broker.put("DurableTopicSubscribers", List.of());
        broker.put("InactiveDurableTopicSubscribers", List.of());
        mbeans.put(BROKER, broker);
    }

    /** Answer a read that names an attribute the MBean lacks with an error for the whole read, as ActiveMQ 5.18 does. */
    FakeBroker strictAttributes() {
        strictAttributes = true;
        return this;
    }

    static String queueName(String name) {
        return BROKER + ",destinationType=Queue,destinationName=" + name;
    }

    FakeBroker queue(String name, Map<String, Object> attributes) {
        return queueAs(queueName(name), name, attributes);
    }

    /** A queue registered under an object name that differs from its name, as the broker does for a:b. */
    FakeBroker queueAs(String objectName, String name, Map<String, Object> attributes) {
        Map<String, Object> all = new LinkedHashMap<>();
        all.put("Name", name);
        all.put("QueueSize", 0);
        all.put("EnqueueCount", 0);
        all.put("DequeueCount", 0);
        all.put("ConsumerCount", 0);
        all.put("ProducerCount", 0);
        all.put("InFlightCount", 0);
        all.put("ExpiredCount", 0);
        all.put("DLQ", false);
        all.put("Paused", false);
        all.putAll(attributes);
        return mbean(objectName, all);
    }

    FakeBroker topic(String name, Map<String, Object> attributes) {
        Map<String, Object> all = new LinkedHashMap<>();
        all.put("Name", name);
        all.put("EnqueueCount", 0);
        all.put("DequeueCount", 0);
        all.put("ConsumerCount", 0);
        all.put("ProducerCount", 0);
        all.put("InFlightCount", 0);
        all.put("ExpiredCount", 0);
        all.putAll(attributes);
        return mbean(BROKER + ",destinationType=Topic,destinationName=" + name, all);
    }

    FakeBroker mbean(String objectName, Map<String, Object> attributes) {
        mbeans.put(objectName, new LinkedHashMap<>(attributes));
        return this;
    }

    Map<String, Object> attributes(String objectName) {
        return mbeans.get(objectName);
    }

    void remove(String objectName) {
        mbeans.remove(objectName);
    }

    /** The result of an operation, by its name without the signature; the default result is null. */
    FakeBroker operation(String name, Function<JsonNode, Object> result) {
        operations.put(name, result);
        return this;
    }

    /** Every exec received, as "operation mbean arguments". */
    List<String> calls() {
        synchronized (calls) {
            return List.copyOf(calls);
        }
    }

    FixtureServer.Answer handle(FixtureServer.Received received) {
        JsonNode body = JSON.readTree(received.body());
        String out = body.isArray() ? array(body) : single(body);
        return new FixtureServer.Answer(200, Map.of("Content-Type", "application/json"), out);
    }

    private String array(JsonNode requests) {
        List<Object> out = new ArrayList<>();
        requests.forEach(r -> out.add(answer(r)));
        return JSON.writeValueAsString(out);
    }

    private String single(JsonNode request) {
        return JSON.writeValueAsString(answer(request));
    }

    private Map<String, Object> answer(JsonNode request) {
        Map<String, Object> out = new LinkedHashMap<>();
        String mbean = request.path("mbean").asString("");
        try {
            switch (request.path("type").asString("")) {
                case "search" -> out.put("value", search(mbean));
                case "read" -> out.put("value", read(mbean, request.get("attribute")));
                case "exec" -> out.put("value", exec(mbean, request));
                default -> throw new Refusal("java.lang.IllegalArgumentException", "unsupported");
            }
            out.put("status", 200);
            out.put("timestamp", 1797442467);
        } catch (Missing e) {
            out.put("error_type", "javax.management.InstanceNotFoundException");
            out.put("error", mbean);
            out.put("status", 404);
        } catch (Refusal e) {
            out.put("error_type", e.type);
            out.put("error", e.getMessage());
            out.put("status", 500);
        }
        return out;
    }

    private static final class Missing extends RuntimeException {}

    private Map<String, Object> find(String mbean) {
        for (Map.Entry<String, Map<String, Object>> e : mbeans.entrySet()) {
            if (MBeans.same(e.getKey(), mbean)) {
                return e.getValue();
            }
        }
        throw new Missing();
    }

    private Object read(String mbean, JsonNode attributes) {
        Map<String, Object> all = find(mbean);
        if (attributes == null || attributes.isEmpty()) {
            return all;
        }
        Map<String, Object> some = new LinkedHashMap<>();
        if (strictAttributes) {
            attributes.forEach(a -> {
                if (!all.containsKey(a.asString())) {
                    throw new Refusal(
                            "javax.management.AttributeNotFoundException", "No such attribute: " + a.asString());
                }
            });
        }
        attributes.forEach(a -> some.put(a.asString(), all.get(a.asString())));
        return some;
    }

    private Object exec(String mbean, JsonNode request) {
        find(mbean);
        String operation = request.path("operation").asString("");
        JsonNode arguments = request.path("arguments");
        calls.add(operation + " " + mbean + " " + arguments);
        Function<JsonNode, Object> result = operations.get(operation.substring(0, operation.indexOf('(')));
        return result == null ? null : result.apply(arguments);
    }

    private List<String> search(String pattern) {
        boolean extras = pattern.endsWith(",*");
        Map<String, String> wanted = MBeans.keys(extras ? pattern.substring(0, pattern.length() - 2) : pattern);
        List<String> out = new ArrayList<>();
        for (String name : mbeans.keySet()) {
            Map<String, String> keys = MBeans.keys(name);
            if (!extras && keys.size() != wanted.size()) {
                continue;
            }
            boolean all = true;
            for (Map.Entry<String, String> w : wanted.entrySet()) {
                String have = keys.get(w.getKey());
                all &= have != null && (w.getValue().equals("*") || w.getValue().equals(have));
            }
            if (all) {
                out.add(name);
            }
        }
        return out;
    }
}
