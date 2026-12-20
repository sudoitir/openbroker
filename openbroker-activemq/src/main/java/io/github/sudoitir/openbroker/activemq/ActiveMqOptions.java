package io.github.sudoitir.openbroker.activemq;

import io.github.sudoitir.openbroker.BrokerException;
import io.github.sudoitir.openbroker.ClusterSpec;
import io.github.sudoitir.openbroker.ConnectionSchema;
import io.github.sudoitir.openbroker.Dispatch;
import io.github.sudoitir.openbroker.ErrorInfo;
import io.github.sudoitir.openbroker.ErrorReasons;
import io.github.sudoitir.openbroker.OptionSpec;
import io.github.sudoitir.openbroker.Status;
import java.time.Duration;
import java.time.format.DateTimeParseException;
import java.util.List;
import java.util.Optional;

/**
 * The connection options of the ActiveMQ Classic driver, keyed as in {@link #SCHEMA}, and the protocol names of its
 * endpoints: the Jolokia agent at a {@code jolokia} endpoint on the {@code MANAGEMENT} plane ({@code
 * http://host:8161/api/jolokia}), and OpenWire at an {@code openwire} endpoint on the {@code DATA} plane ({@code
 * tcp://host:61616} or {@code ssl://host:61617}).
 */
public final class ActiveMqOptions {

    /** The protocol of a management endpoint: the broker's Jolokia agent, over {@code http} or {@code https}. */
    public static final String JOLOKIA = "jolokia";
    /** The protocol of a data endpoint: an OpenWire transport connector, over {@code tcp} or {@code ssl}. */
    public static final String OPENWIRE = "openwire";

    /** The polling period of the watch, as an ISO-8601 duration. */
    public static final String WATCH_INTERVAL = "activemq.watch_interval";

    public static final String DEFAULT_WATCH_INTERVAL = "PT10S";

    /** Which declared nodes share one message store. */
    public static final String STORE_GROUPS = "activemq.store_groups";

    /** The shortest watch interval. */
    public static final Duration MIN_WATCH_INTERVAL = Duration.ofSeconds(1);

    public static final ConnectionSchema SCHEMA = new ConnectionSchema(List.of(
            new OptionSpec(
                    WATCH_INTERVAL,
                    OptionSpec.Type.DURATION,
                    false,
                    false,
                    Optional.of(DEFAULT_WATCH_INTERVAL),
                    List.of(),
                    "How often the watch reads the broker's queues, topics and consumers, as an ISO-8601 duration of"
                            + " one second or more.",
                    Optional.empty()),
            new OptionSpec(
                    STORE_GROUPS,
                    OptionSpec.Type.STRING,
                    false,
                    false,
                    Optional.of(""),
                    List.of(),
                    "Which declared nodes share one message store: groups separated by ';', the node ids of a group"
                            + " separated by ',' (such as broker-a1,broker-a2;broker-b1,broker-b2). A node in no group"
                            + " has its own store. At most one node of a group serves; nodes of different groups are"
                            + " brokers of one network.",
                    Optional.empty())));

    private ActiveMqOptions() {}

    /** The watch interval of {@code spec}, at least {@link #MIN_WATCH_INTERVAL}. */
    public static Duration watchInterval(ClusterSpec spec) {
        String text = spec.option(WATCH_INTERVAL, DEFAULT_WATCH_INTERVAL);
        try {
            Duration interval = Duration.parse(text);
            if (interval.compareTo(MIN_WATCH_INTERVAL) >= 0) {
                return interval;
            }
        } catch (DateTimeParseException e) {
            throw invalid(text, e);
        }
        throw invalid(text, null);
    }

    private static BrokerException invalid(String text, DateTimeParseException cause) {
        return new BrokerException(
                Status.INVALID_ARGUMENT,
                ErrorInfo.of(ErrorReasons.INVALID_ARGUMENT),
                Dispatch.NOT_SENT,
                null,
                WATCH_INTERVAL + " is an ISO-8601 duration of one second or more, such as PT10S, not '" + text + "'.",
                cause);
    }
}
