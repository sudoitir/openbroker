package io.github.sudoitir.openbroker.kafka;

import io.github.sudoitir.openbroker.ConnectionSchema;
import io.github.sudoitir.openbroker.OptionSpec;
import java.util.List;
import java.util.Optional;

/**
 * The connection options of the Kafka driver, keyed as in {@link #SCHEMA}. The bootstrap servers
 * are the cluster's {@code DATA} endpoints with protocol {@value #PROTOCOL}, as {@code host:port}.
 */
public final class KafkaOptions {

    /** The protocol of an endpoint that is a bootstrap server. */
    public static final String PROTOCOL = "kafka";

    public static final String SECURITY_PROTOCOL = "security.protocol";
    public static final String SASL_MECHANISM = "sasl.mechanism";
    public static final String CLIENT_ID = "client.id";
    /**
     * The hosts a broker may be at, separated by commas: a name, or {@code *.} and a domain for every name below it.
     * A cluster tells its clients where its brokers are, so without this they, and a token of the connection, go
     * wherever it says. Nothing is sent to any other host. It takes TLS, which proves the name; a name outside ASCII is
     * given in its xn-- form. Absent allows every host.
     */
    public static final String BROKER_HOSTS = "broker.hosts";
    /** How often the watch reads the cluster, as an ISO-8601 duration such as {@code PT10S}. */
    public static final String WATCH_INTERVAL = "watch.interval";
    /**
     * How long building a SASL channel may take once the socket is open, as an ISO-8601 duration. Kafka charges a
     * broker's name lookup and login to its connection setup, so its own 10 s default is kept when the caller's
     * connect timeout is shorter; this option raises or lowers that floor.
     */
    public static final String SETUP_GRACE = "setup.grace";

    /** The schema registry this cluster is managed through: {@code none} or {@code confluent}. */
    public static final String REGISTRY_KIND = "registry.kind";

    /** The registry's base URL, such as {@code https://registry.example:8081}. */
    public static final String REGISTRY_URL = "registry.url";

    /** The registry's credential, as {@code user:password}; sensitive, and never echoed. */
    public static final String REGISTRY_CREDENTIALS = "registry.credentials";

    /** The Kafka Connect cluster's REST URL, such as {@code https://connect.example:8083}. */
    public static final String CONNECT_URL = "connect.url";

    /** The Connect cluster's credential, as {@code user:password}; sensitive, and never echoed. */
    public static final String CONNECT_CREDENTIALS = "connect.credentials";

    public static final String REGISTRY_NONE = "none";
    public static final String REGISTRY_CONFLUENT = "confluent";

    public static final String PLAINTEXT = "PLAINTEXT";

    public static final String SSL = "SSL";
    public static final String SASL_PLAINTEXT = "SASL_PLAINTEXT";
    public static final String SASL_SSL = "SASL_SSL";

    public static final String PLAIN = "PLAIN";
    public static final String SCRAM_SHA_256 = "SCRAM-SHA-256";
    public static final String SCRAM_SHA_512 = "SCRAM-SHA-512";
    public static final String OAUTHBEARER = "OAUTHBEARER";

    public static final String DEFAULT_CLIENT_ID = "openbroker";
    public static final String DEFAULT_WATCH_INTERVAL = "PT10S";

    /**
     * Kafka's own default for {@code socket.connection.setup.timeout.ms}. A client built with less than this
     * abandons a socket that is still naming its broker or logging in, which a slow reverse DNS or a stopped
     * policy server makes ordinary; Kafka then disconnects before it reads a single API version.
     */
    public static final String DEFAULT_SETUP_GRACE = "PT10S";

    public static final ConnectionSchema SCHEMA = new ConnectionSchema(List.of(
            new OptionSpec(
                    SECURITY_PROTOCOL,
                    OptionSpec.Type.STRING,
                    false,
                    false,
                    Optional.of(PLAINTEXT),
                    List.of(PLAINTEXT, SSL, SASL_PLAINTEXT, SASL_SSL),
                    "How the clients reach the brokers: in the clear or over TLS, with or without SASL.",
                    Optional.empty()),
            new OptionSpec(
                    SASL_MECHANISM,
                    OptionSpec.Type.STRING,
                    false,
                    false,
                    Optional.of(PLAIN),
                    List.of(PLAIN, SCRAM_SHA_256, SCRAM_SHA_512, OAUTHBEARER),
                    "The SASL mechanism, read when the security protocol is a SASL one.",
                    Optional.empty()),
            new OptionSpec(
                    CLIENT_ID,
                    OptionSpec.Type.STRING,
                    false,
                    false,
                    Optional.of(DEFAULT_CLIENT_ID),
                    List.of(),
                    "The client id the brokers see in their logs and quotas.",
                    Optional.empty()),
            new OptionSpec(
                    BROKER_HOSTS,
                    OptionSpec.Type.STRING,
                    false,
                    false,
                    Optional.empty(),
                    List.of(),
                    "The hosts a broker may be at, separated by commas: a name, or *. and a domain for every name below"
                            + " it. A broker the cluster names elsewhere is refused before anything is sent to it. It"
                            + " needs TLS. Without it every host is allowed.",
                    Optional.empty()),
            new OptionSpec(
                    WATCH_INTERVAL,
                    OptionSpec.Type.DURATION,
                    false,
                    false,
                    Optional.of(DEFAULT_WATCH_INTERVAL),
                    List.of(),
                    "How often the watch reads the cluster, as an ISO-8601 duration of one second or more."
                            + " Kafka sends no events, so changes show up this late at most.",
                    Optional.empty()),
            new OptionSpec(
                    SETUP_GRACE,
                    OptionSpec.Type.DURATION,
                    false,
                    false,
                    Optional.of(DEFAULT_SETUP_GRACE),
                    List.of(),
                    "How long building a connection may take once its socket is open. Kafka counts naming the"
                            + " broker and logging in against it, so a slow reverse DNS ends the connection instead.",
                    Optional.empty()),
            new OptionSpec(
                    REGISTRY_KIND,
                    OptionSpec.Type.STRING,
                    false,
                    false,
                    Optional.of(REGISTRY_NONE),
                    List.of(REGISTRY_NONE, REGISTRY_CONFLUENT),
                    "The schema registry this cluster's subjects, versions and compatibility are managed"
                            + " through. With none, the schema catalog is unavailable and records stay undecoded.",
                    Optional.empty()),
            new OptionSpec(
                    REGISTRY_URL,
                    OptionSpec.Type.URI,
                    false,
                    false,
                    Optional.empty(),
                    List.of(),
                    "A Confluent-compatible registry's base URL, including any prefix the registry is"
                            + " served under.",
                    Optional.empty()),
            new OptionSpec(
                    REGISTRY_CREDENTIALS,
                    OptionSpec.Type.STRING,
                    false,
                    true,
                    Optional.empty(),
                    List.of(),
                    "The registry's credential as user:password. Never logged, never shown in an exception,"
                            + " never returned by a read.",
                    Optional.empty()),
            new OptionSpec(
                    CONNECT_URL,
                    OptionSpec.Type.URI,
                    false,
                    false,
                    Optional.empty(),
                    List.of(),
                    "The REST URL of the Kafka Connect cluster this cluster's connectors are managed through,"
                            + " including any prefix it is served under. Without it the connector catalog is unavailable.",
                    Optional.empty()),
            new OptionSpec(
                    CONNECT_CREDENTIALS,
                    OptionSpec.Type.STRING,
                    false,
                    true,
                    Optional.empty(),
                    List.of(),
                    "The Connect cluster's credential as user:password. Never logged, never shown in an exception,"
                            + " never returned by a read.",
                    Optional.empty())));

    private KafkaOptions() {}
}
