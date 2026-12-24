package io.github.sudoitir.openbroker.kafka.admin;

import io.github.sudoitir.openbroker.BrokerException;
import io.github.sudoitir.openbroker.CallInfo;
import io.github.sudoitir.openbroker.ClusterSpec;
import io.github.sudoitir.openbroker.ConnectOptions;
import io.github.sudoitir.openbroker.CredentialSource;
import io.github.sudoitir.openbroker.Credentials;
import io.github.sudoitir.openbroker.Deadline;
import io.github.sudoitir.openbroker.Dispatch;
import io.github.sudoitir.openbroker.Endpoint;
import io.github.sudoitir.openbroker.ErrorReasons;
import io.github.sudoitir.openbroker.NodeId;
import io.github.sudoitir.openbroker.NodeSpec;
import io.github.sudoitir.openbroker.Outcome;
import io.github.sudoitir.openbroker.Permit;
import io.github.sudoitir.openbroker.Plane;
import io.github.sudoitir.openbroker.Status;
import io.github.sudoitir.openbroker.access.Assessment;
import io.github.sudoitir.openbroker.access.Capability;
import io.github.sudoitir.openbroker.kafka.KafkaOptions;
import io.github.sudoitir.openbroker.kafka.security.BrokerHosts;
import io.github.sudoitir.openbroker.kafka.security.CredentialCallbackHandler;
import io.github.sudoitir.openbroker.kafka.security.TlsEngineFactory;
import io.github.sudoitir.openbroker.model.ResourceId;
import io.github.sudoitir.openbroker.spi.DriverContext;
import io.github.sudoitir.openbroker.support.Deadlines;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.Stream;
import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.DescribeClusterOptions;
import org.apache.kafka.common.config.SaslConfigs;
import org.apache.kafka.common.config.SslConfigs;
import org.apache.kafka.common.config.types.Password;
import org.jspecify.annotations.Nullable;

/**
 * What every facet of one connection shares: the cluster's bootstrap servers, the credentials, the
 * caller's options, and the Admin client, made on first use. Thread-safe.
 *
 * <p>The cluster is addressed as a whole, so a call is attributed to the node {@link #CLUSTER}. The
 * Admin client logs in with the {@code MANAGEMENT} plane's credentials; the producers and consumers
 * of the messaging surface build their configuration with {@link #clientConfig} for the {@code DATA}
 * plane's.
 */
public final class KafkaCluster implements AutoCloseable {

    /** The node a call to the cluster as a whole is attributed to. */
    public static final NodeId CLUSTER = NodeId.of("cluster");

    private static final Duration CLOSE_WAIT = Duration.ofSeconds(2);

    /** How long a table with a silent broker is kept before the silent brokers are asked again. */
    private static final Duration INCOMPLETE_RETRY = Duration.ofSeconds(30);

    private static final long RECONNECT_BACKOFF_MS = 200;
    private static final long RECONNECT_BACKOFF_MAX_MS = 2000;

    private final CredentialSource credentials;
    private final DriverContext context;
    private final Function<Map<String, Object>, Admin> adminFactory;
    private final AtomicReference<ClusterSpec> spec;
    /** Counts the reconfigures. */
    private final AtomicLong moves = new AtomicLong();

    private @Nullable Admin admin;
    private final AtomicReference<@Nullable ClusterFeatures> features = new AtomicReference<>();
    /** The API table of every broker (ADR-0051), kept once at least one broker has answered. */
    private final AtomicReference<@Nullable ClusterApis> apiTable = new AtomicReference<>();
    /** Guards {@link #generation} with every store of what was read and every decision taken from it. */
    private final Object epoch = new Object();
    /** Counts the times the connection started over, so an answer read before one is never stored after it. */
    private long generation;
    /** When the table was read: an incomplete one is read again after {@link #INCOMPLETE_RETRY}. */
    private volatile @Nullable Instant apiTableAt;
    /** What each broker answered to the API probe, by address, so a connection asks each of them once. */
    private final Map<String, ApiVersions.Keys> answers = new ConcurrentHashMap<>();
    /** A spec the broker refused, or one probe that succeeded. The first decision sticks for this connection. */
    private final Map<Capability, Assessment> decided = new ConcurrentHashMap<>();

    private boolean closed;

    public KafkaCluster(ClusterSpec spec, CredentialSource credentials, DriverContext context) {
        this(spec, credentials, context, Admin::create);
    }

    /** Names this connection's logins, which Kafka would otherwise share with another connection's. */
    private final String loginOwner = UUID.randomUUID().toString();

    /** Like the connection's, with the Admin client made by {@code adminFactory}: a test counts its calls. */
    public KafkaCluster(
            ClusterSpec spec,
            CredentialSource credentials,
            DriverContext context,
            Function<Map<String, Object>, Admin> adminFactory) {
        this.spec = new AtomicReference<>(spec);
        this.credentials = credentials;
        this.context = context;
        this.adminFactory = adminFactory;
    }

    public ConnectOptions options() {
        return context.options();
    }

    /** A connection option, or the fallback when it was not set. A reconfigure is visible on the next read. */
    public String option(String key, String fallback) {
        return spec.get().option(key, fallback);
    }

    /** How often the watch reads the cluster, and so how old the shared topic description may be. */
    public Duration watchInterval() {
        String text = spec.get().option(KafkaOptions.WATCH_INTERVAL, KafkaOptions.DEFAULT_WATCH_INTERVAL);
        try {
            Duration interval = Duration.parse(text);
            if (interval.compareTo(Duration.ofSeconds(1)) < 0) {
                throw new IllegalArgumentException(text);
            }
            return interval;
        } catch (RuntimeException e) {
            throw KafkaErrors.refused(
                    Status.INVALID_ARGUMENT,
                    ErrorReasons.INVALID_ARGUMENT,
                    KafkaOptions.WATCH_INTERVAL + " is an ISO-8601 duration of one second or more, such as PT10S.");
        }
    }

    /** Points the connection at a new cluster description; the next call uses a new Admin client. */
    public void reconfigure(ClusterSpec spec) {
        moves.incrementAndGet();
        this.spec.set(spec);
        features.set(null);
        forgetBrokers();
        decided.clear();
        closeAdmin();
    }

    /** A capability already decided on this connection, such as a spec the broker refused. */
    Optional<Assessment> decided(Capability capability) {
        return Optional.ofNullable(decided.get(capability));
    }

    /**
     * Keeps the first decision for {@code capability}. A refusal is therefore not retried on this connection, and a
     * later success does not overwrite it.
     */
    Assessment decide(Capability capability, Assessment assessment) {
        Assessment raced = decided.putIfAbsent(capability, assessment);
        return raced == null ? assessment : raced;
    }

    /** {@code ListOffsets}. Earliest-local needs version 8 and latest-tiered needs version 9 (Kafka 3.9). */
    private static final short LIST_OFFSETS = 2;

    private static final int TIERED_OFFSET_VERSION = 9;

    /** Earliest-local and latest-tiered offsets, probed once per connection. */
    Assessment tieredOffsets() {
        Optional<Assessment> known = decided(KafkaAccess.TIERED_OFFSETS);
        if (known.isPresent()) {
            return known.get();
        }
        Deadline deadline = Deadlines.current(options());
        Optional<Assessment> probed =
                call("features.tiered-offsets", Optional.empty(), deadline, ClusterFeatures::assessTieredOffsets);
        return decide(KafkaAccess.TIERED_OFFSETS, probed.orElseGet(() -> tieredFromApiVersions(deadline)));
    }

    /**
     * No partition existed to send the offset spec. The API table is the broker's answer: a ListOffsets version below
     * 9 cannot carry earliest-local and latest-tiered offsets.
     */
    private Assessment tieredFromApiVersions(Deadline deadline) {
        Optional<ApiVersions.Keys> keys = apiKeys(deadline).get();
        if (keys.isEmpty()) {
            return Assessment.unknown(
                    "No broker answered with the API keys it serves, so earliest local and latest tiered offsets"
                            + " were not assessed.");
        }
        int version = keys.get().newest().getOrDefault(LIST_OFFSETS, -1);
        if (version < TIERED_OFFSET_VERSION) {
            return Assessment.unavailable(
                    "This broker serves ListOffsets version " + version
                            + ", which does not include earliest local and latest tiered offsets.",
                    Optional.empty());
        }
        return Assessment.available(
                "The broker's ListOffsets version includes earliest local and latest tiered offsets.");
    }

    /** Whether the brokers run an ACL authorizer, probed once per connection. */
    public Assessment authorizer() {
        return FacetProbes.authorizer(this);
    }

    /** Whether the cluster serves the client quota APIs, probed once per connection. */
    public Assessment clientQuotas() {
        return FacetProbes.clientQuotas(this);
    }

    /** What the cluster is and offers, read on first use and kept until the connection is pointed elsewhere. */
    public ClusterFeatures features() {
        ClusterFeatures known = features.get();
        return known != null ? known : readFeatures();
    }

    /**
     * Drops what the brokers answered and every decision taken from it, so that the next read asks them again. A
     * probe that began before this call cannot store its answer after it.
     */
    void forgetBrokers() {
        synchronized (epoch) {
            generation++;
            answers.clear();
            apiTable.set(null);
            apiTableAt = null;
            ApiRequirements.ALL.forEach(requirement -> decided.remove(requirement.capability()));
            decided.remove(KafkaAccess.TIERED_OFFSETS);
        }
    }

    private long generation() {
        synchronized (epoch) {
            return generation;
        }
    }

    /** Reads what the cluster is and offers again, and keeps it. */
    public ClusterFeatures readFeatures() {
        // An explicit re-read sees a broker upgraded in place: what the brokers answered, and what was decided
        // from it, is asked again.
        forgetBrokers();
        Deadline deadline = Deadlines.current(options());
        return call("features.read", Optional.empty(), deadline, (admin, await) -> {
            ClusterFeatures read = ClusterFeatures.read(admin, await, apiKeys(deadline));
            features.set(read);
            return read;
        });
    }

    /** The cluster's features, read with {@code admin} for a call already admitted when not yet known. */
    ClusterFeatures features(Admin admin, Await await) {
        ClusterFeatures known = features.get();
        if (known == null) {
            Deadline deadline = Deadlines.current(options());
            known = ClusterFeatures.read(admin, await, apiKeys(deadline));
            features.set(known);
        }
        return known;
    }

    /**
     * The API keys the bootstrap brokers serve together, asked of every address and within the time left. A cluster
     * below Kafka 3.3 has no other name, and the floor of this driver is read from it before any Admin call (ADR-0051).
     * A probe that gets no answer leaves the cluster unnamed rather than refused, so a quiet broker is not mistaken
     * for an old one.
     */
    Supplier<Optional<ApiVersions.Keys>> apiKeys(Deadline deadline) {
        return () -> {
            ClusterApis table = probe(List.of(bootstrapServers().split(",")), deadline);
            return table.any() ? Optional.of(table.keys()) : Optional.empty();
        };
    }

    /** Asks each broker once per connection: an answer is kept, a silence is asked again. */
    private ClusterApis probe(List<String> addresses, Deadline deadline) {
        List<String> asked =
                ApiVersions.cap(addresses.stream().map(String::strip).toList());
        long started = generation();
        Map<String, ApiVersions.Keys> have = new LinkedHashMap<>();
        List<String> missing = new ArrayList<>();
        for (String address : asked) {
            ApiVersions.Keys known = answers.get(address);
            if (known != null) {
                have.put(address, known);
            } else if (mayReach(address)) {
                // One the connection may not reach counts as silent.
                missing.add(address);
            }
        }
        if (!missing.isEmpty()) {
            Duration left = deadline.remaining(options().clock());
            String protocol = spec.get().option(KafkaOptions.SECURITY_PROTOCOL, KafkaOptions.PLAINTEXT);
            Map<String, ApiVersions.Keys> fresh = ApiVersions.readEach(
                    missing,
                    options().tls(),
                    protocol.equals(KafkaOptions.SSL) || protocol.equals(KafkaOptions.SASL_SSL),
                    Deadline.after(left, options().clock()),
                    options().clock());
            have.putAll(fresh);
            synchronized (epoch) {
                if (started == generation) {
                    answers.putAll(fresh);
                }
            }
        }
        return ClusterApis.of(
                have.values(), asked.size(), addresses.stream().distinct().count() > asked.size());
    }

    /**
     * What every broker serves together: the table of each advertised broker, intersected (ADR-0051). Read once, and
     * kept when at least one broker answered; a table nobody answered is asked again.
     */
    ClusterApis apis(Admin admin, Await await, Deadline deadline) {
        ClusterApis known = cachedApis();
        if (known != null) {
            return known;
        }
        long started = generation();
        List<String> advertised = advertisedBrokers(admin, await);
        ClusterApis read = advertised.isEmpty()
                ? probe(List.of(bootstrapServers().split(",")), deadline)
                : probe(advertised, deadline);
        if (!read.any() && !advertised.isEmpty()) {
            read = probe(List.of(bootstrapServers().split(",")), deadline);
        }
        if (read.any()) {
            synchronized (epoch) {
                if (started == generation) {
                    apiTable.set(read);
                    apiTableAt = Instant.now(options().clock());
                }
            }
        }
        return read;
    }

    /** The table read earlier, unless a broker was silent and it is time to ask again. */
    private @Nullable ClusterApis cachedApis() {
        ClusterApis known = apiTable.get();
        Instant at = apiTableAt;
        if (known == null || at == null) {
            return null;
        }
        boolean due = !known.complete() && Instant.now(options().clock()).isAfter(at.plus(INCOMPLETE_RETRY));
        return due ? null : known;
    }

    /** Fixes what the brokers serve, so a test does not probe sockets. */
    void useApis(ClusterApis table) {
        apiTable.set(table);
        apiTableAt = Instant.now(options().clock());
    }

    /** The API table, reading it with a call of its own when it is not yet known. */
    ClusterApis apis() {
        ClusterApis known = cachedApis();
        if (known != null) {
            return known;
        }
        Deadline deadline = Deadlines.current(options());
        return call("features.apis", Optional.empty(), deadline, (admin, await) -> apis(admin, await, deadline));
    }

    /** The brokers the cluster advertises, as {@code host:port}; empty when it would not say. */
    private static List<String> advertisedBrokers(Admin admin, Await await) {
        try {
            return await
                    .get(admin.describeCluster(new DescribeClusterOptions().timeoutMs(await.timeoutMs()))
                            .nodes())
                    .stream()
                    .map(node -> node.host() + ":" + node.port())
                    .toList();
        } catch (BrokerException _) {
            return List.of();
        }
    }

    /** One capability the API table decides; unknown when the cluster cannot be asked. */
    public Assessment versionAssessment(Capability capability) {
        try {
            return versionAssessments().getOrDefault(capability, Assessment.unknown("Not decided by the API table."));
        } catch (BrokerException e) {
            return Assessment.unknown(e.getMessage());
        }
    }

    /**
     * The capabilities the API table decides. A capability whose version the brokers lack is decided here, once, so
     * every later call refuses it without sending (ADR-0051); one a broker rejected earlier keeps that decision.
     */
    Map<Capability, Assessment> versionAssessments() {
        ClusterApis table = apis();
        Map<Capability, Assessment> out = new LinkedHashMap<>();
        for (ApiRequirements.Requirement requirement : ApiRequirements.ALL) {
            out.put(requirement.capability(), decidedBy(requirement, table));
        }
        return out;
    }

    /** The decision for one capability from the table, kept when it is a lack. */
    Assessment decidedBy(ApiRequirements.Requirement requirement, ClusterApis table) {
        Optional<Assessment> known = decided(requirement.capability());
        if (known.isPresent()) {
            return known.get();
        }
        Assessment assessed = requirement.assess(table);
        if (assessed.status() != Assessment.Status.UNAVAILABLE) {
            return assessed;
        }
        synchronized (epoch) {
            // A lack read from a table the connection has since dropped is told to the caller and not kept.
            return apiTable.get() == table ? decide(requirement.capability(), assessed) : assessed;
        }
    }

    /** The nodes the caller named, as they are known without asking the cluster: the nodes of the spec, else its endpoints. */
    public List<NodeSpec> declaredNodes() {
        ClusterSpec current = spec.get();
        if (!current.nodes().isEmpty()) {
            return current.nodes();
        }
        List<NodeSpec> out = new ArrayList<>();
        for (Endpoint e : current.clusterEndpoints()) {
            if (e.plane() == Plane.DATA && e.protocol().equals(KafkaOptions.PROTOCOL)) {
                out.add(new NodeSpec(NodeId.of("bootstrap-" + (out.size() + 1)), List.of(e)));
            }
        }
        return out;
    }

    /** The bootstrap servers: the {@code kafka} endpoints of the data plane, the cluster's first. */
    public String bootstrapServers() {
        return bootstrapServers(spec.get());
    }

    private static String bootstrapServers(ClusterSpec spec) {
        Set<String> servers = bootstrapOf(spec);
        if (servers.isEmpty()) {
            throw KafkaErrors.refused(
                    Status.INVALID_ARGUMENT,
                    ErrorReasons.ENDPOINT_NOT_FOUND,
                    "A Kafka cluster is reached at bootstrap servers: give it a DATA endpoint with protocol "
                            + KafkaOptions.PROTOCOL
                            + ", such as broker-1:9092.");
        }
        return String.join(",", servers);
    }

    private static Set<String> bootstrapOf(ClusterSpec spec) {
        Set<String> servers = new LinkedHashSet<>();
        for (Endpoint e : spec.clusterEndpoints()) {
            addBootstrap(servers, e);
        }
        Optional<BrokerHosts> hosts = brokerHosts(spec);
        for (String server : servers) {
            if (hosts.isPresent() && !hosts.get().allow(Sockets.host(server))) {
                throw KafkaErrors.refused(
                        Status.INVALID_ARGUMENT,
                        ErrorReasons.INVALID_ARGUMENT,
                        "The bootstrap server " + server + " is not at one of " + KafkaOptions.BROKER_HOSTS + ".");
            }
        }
        // A node's address may be one the cluster gave: it is left out, as it would be when the cluster gave it now.
        for (NodeSpec n : spec.nodes()) {
            n.endpoints().stream()
                    .filter(e -> hosts.isEmpty() || hosts.get().allow(Sockets.host(e.address())))
                    .forEach(e -> addBootstrap(servers, e));
        }
        return servers;
    }

    private static void addBootstrap(Set<String> servers, Endpoint e) {
        if (e.plane() == Plane.DATA && e.protocol().equals(KafkaOptions.PROTOCOL)) {
            servers.add(e.address());
        }
    }

    /**
     * The settings every Kafka client of this connection starts from: bootstrap servers, client id,
     * security and the login of {@code plane}'s credentials, and the connection and call timeouts.
     * The credentials are asked for again at every call, so a rotation reaches the next client.
     */
    public Map<String, Object> clientConfig(Plane plane) {
        ClusterSpec current = spec.get();
        Map<String, Object> config = new LinkedHashMap<>();
        config.put(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers(current));
        config.put(
                CommonClientConfigs.CLIENT_ID_CONFIG,
                current.option(KafkaOptions.CLIENT_ID, KafkaOptions.DEFAULT_CLIENT_ID));
        long call = options().timeouts().call().toMillis();
        config.put(CommonClientConfigs.REQUEST_TIMEOUT_MS_CONFIG, (int) Math.min(call, Integer.MAX_VALUE));
        config.put(CommonClientConfigs.DEFAULT_API_TIMEOUT_MS_CONFIG, (int) Math.min(call, Integer.MAX_VALUE));
        // A broker that cannot be connected to is tried again after a growing pause, not in a tight loop.
        config.put(CommonClientConfigs.RECONNECT_BACKOFF_MS_CONFIG, RECONNECT_BACKOFF_MS);
        config.put(CommonClientConfigs.RECONNECT_BACKOFF_MAX_MS_CONFIG, RECONNECT_BACKOFF_MAX_MS);
        // Kafka charges a broker's name lookup and SASL login to its connection setup: the socket is open but the
        // channel is not built, so the node stays CONNECTING and this timeout closes it. A reverse DNS with no
        // zone behind it, or a login that reaches a policy server, is therefore a setup timeout unless the budget
        // covers it, and the client then never reads a single API version. The caller's connect timeout is the TCP
        // budget; the setup budget is that or Kafka's own 10 s default, whichever is longer.
        config.put(CommonClientConfigs.SOCKET_CONNECTION_SETUP_TIMEOUT_MS_CONFIG, (int)
                Math.min(setupTimeout(options().timeouts().connect()).toMillis(), Integer.MAX_VALUE));
        String protocol = current.option(KafkaOptions.SECURITY_PROTOCOL, KafkaOptions.PLAINTEXT);
        config.put(CommonClientConfigs.SECURITY_PROTOCOL_CONFIG, protocol);
        boolean tls = protocol.equals(KafkaOptions.SSL) || protocol.equals(KafkaOptions.SASL_SSL);
        brokerHosts(current).ifPresent(hosts -> config.put(TlsEngineFactory.HOSTS, hosts));
        if (tls) {
            // The engine factory asks the TLS provider for every new connection, and verifies the
            // broker's host name against its certificate.
            config.put(SslConfigs.SSL_ENGINE_FACTORY_CLASS_CONFIG, TlsEngineFactory.class);
            config.put(TlsEngineFactory.TLS, options().tls());
        }
        if (protocol.startsWith("SASL_")) {
            String mechanism = current.option(KafkaOptions.SASL_MECHANISM, KafkaOptions.PLAIN);
            config.put(SaslConfigs.SASL_MECHANISM, mechanism);
            config.put(
                    SaslConfigs.SASL_JAAS_CONFIG, new Password(Sasl.loginModule(mechanism, loginOwner + "-" + plane)));
            Sasl.requireForm(mechanism, credentials.forPlane(plane));
            // The handler asks the source for each authentication; the login holds no secret.
            Supplier<Credentials> source = () -> credentialsOf(current, plane);
            config.put(CredentialCallbackHandler.CREDENTIALS, source);
            config.put(SaslConfigs.SASL_CLIENT_CALLBACK_HANDLER_CLASS, CredentialCallbackHandler.class);
            if (mechanism.equals(KafkaOptions.OAUTHBEARER)) {
                config.put(SaslConfigs.SASL_LOGIN_CALLBACK_HANDLER_CLASS, CredentialCallbackHandler.class);
            }
        }
        return config;
    }

    /**
     * The connection setup budget: the caller's TCP connect timeout, or {@link KafkaOptions#SETUP_GRACE} (Kafka's
     * own 10 s default) when that is longer, so a slow name lookup or login does not close a socket that is about
     * to answer. A cluster may raise or lower the floor with that option.
     */
    Duration connectionSetupTimeout() {
        return setupTimeout(options().timeouts().connect());
    }

    /**
     * The credentials for a client that was made for {@code made}. After a reconfigure they may belong to another
     * address, so a client whose own is no longer the connection's gets none. They are asked for first: what they are
     * for is then never newer than what is compared. A connection that moved while they were asked for, even there and
     * back, gives none either.
     */
    private Credentials credentialsOf(ClusterSpec made, Plane plane) {
        long before = moves.get();
        Credentials now = credentials.forPlane(plane);
        ClusterSpec current = spec.get();
        boolean same = moves.get() == before
                && entryOf(current).containsAll(entryOf(made))
                && Stream.of(KafkaOptions.SECURITY_PROTOCOL, KafkaOptions.SASL_MECHANISM, KafkaOptions.BROKER_HOSTS)
                        .allMatch(key -> current.option(key, "").equals(made.option(key, "")));
        if (!same) {
            throw KafkaErrors.refused(
                    Status.UNAVAILABLE,
                    ErrorReasons.UNREACHABLE,
                    "The connection was reconfigured, and this client is of the old one.");
        }
        return now;
    }

    /** Where the connection was pointed. Its nodes come and go with the brokers, so they count only on their own. */
    private static Set<String> entryOf(ClusterSpec spec) {
        Set<String> own = new LinkedHashSet<>();
        spec.clusterEndpoints().forEach(e -> addBootstrap(own, e));
        return own.isEmpty() ? bootstrapOf(spec) : own;
    }

    /** Whether the connection may reach the host of {@code address}, a {@code host:port}. */
    boolean mayReach(String address) {
        return brokerHosts(spec.get())
                .map(hosts -> hosts.allow(Sockets.host(address)))
                .orElse(true);
    }

    private static Optional<BrokerHosts> brokerHosts(ClusterSpec spec) {
        @Nullable String hosts = spec.options().get(KafkaOptions.BROKER_HOSTS);
        if (hosts == null) {
            return Optional.empty();
        }
        String protocol = spec.option(KafkaOptions.SECURITY_PROTOCOL, KafkaOptions.PLAINTEXT);
        if (!protocol.equals(KafkaOptions.SSL) && !protocol.equals(KafkaOptions.SASL_SSL)) {
            throw KafkaErrors.refused(
                    Status.INVALID_ARGUMENT,
                    ErrorReasons.INVALID_ARGUMENT,
                    KafkaOptions.BROKER_HOSTS + " needs a security protocol with TLS, which proves a broker's name.");
        }
        try {
            return Optional.of(BrokerHosts.parse(hosts));
        } catch (IllegalArgumentException e) {
            throw KafkaErrors.refused(
                    Status.INVALID_ARGUMENT,
                    ErrorReasons.INVALID_ARGUMENT,
                    KafkaOptions.BROKER_HOSTS + ": " + e.getMessage() + ".");
        }
    }

    private Duration setupTimeout(Duration connect) {
        String configured = spec.get().option(KafkaOptions.SETUP_GRACE, KafkaOptions.DEFAULT_SETUP_GRACE);
        Duration grace;
        try {
            grace = Duration.parse(configured);
            if (grace.isNegative() || grace.isZero()) {
                throw new IllegalArgumentException(configured);
            }
        } catch (RuntimeException e) {
            throw KafkaErrors.refused(
                    Status.INVALID_ARGUMENT,
                    ErrorReasons.INVALID_ARGUMENT,
                    KafkaOptions.SETUP_GRACE + " is an ISO-8601 duration above zero, such as PT10S.");
        }
        return connect.compareTo(grace) > 0 ? connect : grace;
    }

    /**
     * Runs one call on the Admin client, admitted by the caller's interceptor, within {@code
     * deadline}.
     */
    public <T> T call(String operation, Optional<ResourceId> target, Deadline deadline, AdminCall<T> work) {
        return guarded(operation, Plane.MANAGEMENT, target, deadline, () -> withAdmin(deadline, work));
    }

    /**
     * Runs {@code work} on an Admin client of its own that bootstraps from {@code address} alone, within
     * {@code deadline}, and closes it. What it asks reaches that broker and no other, so a broker that
     * cannot be reached fails by itself instead of holding up the connection's shared client.
     */
    public <T> T withAdminAt(String address, Deadline deadline, AdminCall<T> work) {
        Map<String, Object> config = new LinkedHashMap<>(clientConfig(Plane.MANAGEMENT));
        config.put(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, address);
        Admin own = adminFactory.apply(config);
        try {
            return work.run(own, new Await(deadline, options().clock(), CLUSTER));
        } finally {
            own.close(Duration.ofMillis(100));
        }
    }

    /** Runs {@code work} on the Admin client within {@code deadline}, for a call already admitted. */
    public <T> T withAdmin(Deadline deadline, AdminCall<T> work) {
        return work.run(admin(), new Await(deadline, options().clock(), CLUSTER));
    }

    /**
     * Runs {@code work} as one call to the cluster on {@code plane}: refused if the deadline has
     * passed, admitted by the caller's interceptor, and its failures reported as the SDK's.
     */
    public <T> T guarded(
            String operation, Plane plane, Optional<ResourceId> target, Deadline deadline, Supplier<T> work) {
        ConnectOptions options = options();
        if (deadline.expired(options.clock())) {
            throw Deadlines.exceeded(CLUSTER, Dispatch.NOT_SENT);
        }
        String servers = bootstrapServers();
        try (Permit permit = options.interceptor().admit(new CallInfo(CLUSTER, servers, plane, operation, 1, target))) {
            try {
                T result = work.get();
                permit.complete(Outcome.succeeded(), Optional.empty());
                return result;
            } catch (RuntimeException e) {
                BrokerException failure = KafkaErrors.of(e, CLUSTER);
                permit.complete(Outcome.failed(failure), Optional.empty());
                throw failure;
            }
        }
    }

    /**
     * A view of the connection's Admin client for callers that need Kafka's own API. It follows the
     * client across a reconfiguration, ignores {@code close}, and is not admitted by the caller's
     * interceptor: the connection owns the client.
     */
    public Admin nativeAdmin() {
        return (Admin) Proxy.newProxyInstance(
                Admin.class.getClassLoader(), new Class<?>[] {Admin.class}, (proxy, method, args) -> {
                    if (method.getName().equals("close")) {
                        return null;
                    }
                    try {
                        return method.invoke(admin(), args);
                    } catch (InvocationTargetException e) {
                        throw e.getCause();
                    }
                });
    }

    private synchronized Admin admin() {
        if (closed) {
            throw KafkaErrors.refused(
                    Status.FAILED_PRECONDITION, ErrorReasons.UNREACHABLE, "The connection is closed.");
        }
        if (admin == null) {
            Map<String, Object> config = new LinkedHashMap<>(clientConfig(Plane.MANAGEMENT));
            // A client given a name that does not resolve fails to build, and one given a closed port retries
            // until its deadline: it is given the servers that accept a connection, or the call fails here.
            config.put(
                    CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG,
                    String.join(
                            ",",
                            Bootstrap.reachable(
                                    List.of(bootstrapServers().split(",")),
                                    options().timeouts().connect(),
                                    options().clock())));
            admin = adminFactory.apply(config);
        }
        return admin;
    }

    private synchronized void closeAdmin() {
        if (admin != null) {
            admin.close(CLOSE_WAIT);
            admin = null;
        }
    }

    @Override
    public void close() {
        closeAdmin();
        synchronized (this) {
            closed = true;
        }
    }

    /** One unit of work on the Admin client. */
    @FunctionalInterface
    public interface AdminCall<T> {
        T run(Admin admin, Await await);
    }
}
