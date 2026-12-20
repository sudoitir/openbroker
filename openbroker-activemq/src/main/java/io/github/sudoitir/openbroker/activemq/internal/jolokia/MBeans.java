package io.github.sudoitir.openbroker.activemq.internal.jolokia;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;

/**
 * ActiveMQ Classic JMX object names. The broker's name is not known up front, so it is resolved with
 * {@link #BROKER_SEARCH_PATTERN}. A destination whose name has a character JMX or the broker encodes is
 * never named by concatenation: {@link #plain} says which names may be.
 */
public final class MBeans {

    public static final String DOMAIN = "org.apache.activemq";
    public static final String BROKER_SEARCH_PATTERN = DOMAIN + ":type=Broker,brokerName=*";

    private static final Pattern PLAIN = Pattern.compile("[A-Za-z0-9._-]+");

    private MBeans() {}

    /** Whether the broker's object name for this destination is the destination name itself. */
    public static boolean plain(String name) {
        return PLAIN.matcher(name).matches();
    }

    public static String queue(String broker, String name) {
        return destination(broker, "Queue", name);
    }

    public static String topic(String broker, String name) {
        return destination(broker, "Topic", name);
    }

    private static String destination(String broker, String type, String name) {
        if (!plain(name)) {
            throw new IllegalArgumentException("Resolve " + name + " through the broker's listing");
        }
        return broker + ",destinationType=" + type + ",destinationName=" + name;
    }

    public static String queuesPattern(String broker) {
        return broker + ",destinationType=Queue,destinationName=*";
    }

    public static String topicsPattern(String broker) {
        return broker + ",destinationType=Topic,destinationName=*";
    }

    public static String connectionsPattern(String broker) {
        return broker + ",connector=clientConnectors,connectorName=*,connectionViewType=*,connectionName=*";
    }

    public static String consumersPattern(String broker) {
        return broker + ",destinationType=*,destinationName=*,endpoint=Consumer,*";
    }

    public static String producersPattern(String broker) {
        return broker + ",destinationType=*,destinationName=*,endpoint=Producer,*";
    }

    /** The bridges a broker's network connectors hold: those it dialled and, for a duplex connector, those accepted. */
    public static List<String> networkBridgesPatterns(String broker) {
        return List.of(
                broker + ",connector=networkConnectors,networkConnectorName=*,networkBridge=*",
                broker + ",connector=duplexNetworkConnectors,networkConnectorName=*,networkBridge=*");
    }

    /**
     * The key properties of an object name, in the order written. Names are never compared as text: a search
     * answers in registration order and an attribute holding a name answers in canonical order.
     */
    public static Map<String, String> keys(String objectName) {
        Map<String, String> out = new LinkedHashMap<>();
        int colon = objectName.indexOf(':');
        String rest = colon < 0 ? objectName : objectName.substring(colon + 1);
        StringBuilder token = new StringBuilder();
        boolean quoted = false;
        for (int i = 0; i <= rest.length(); i++) {
            char c = i < rest.length() ? rest.charAt(i) : ',';
            if (c == '"') {
                quoted = !quoted;
            }
            if (c == ',' && !quoted) {
                int eq = token.indexOf("=");
                if (eq > 0) {
                    out.put(token.substring(0, eq), token.substring(eq + 1));
                }
                token.setLength(0);
            } else {
                token.append(c);
            }
        }
        return out;
    }

    /** Whether two object names have the same key properties, whatever their order. */
    public static boolean same(String a, String b) {
        return keys(a).equals(keys(b));
    }
}
