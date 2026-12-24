package io.github.sudoitir.openbroker.kafka.admin;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.sudoitir.openbroker.BrokerException;
import io.github.sudoitir.openbroker.ClusterSpec;
import io.github.sudoitir.openbroker.ConnectOptions;
import io.github.sudoitir.openbroker.CredentialSource;
import io.github.sudoitir.openbroker.Credentials;
import io.github.sudoitir.openbroker.Endpoint;
import io.github.sudoitir.openbroker.ErrorReasons;
import io.github.sudoitir.openbroker.NodeId;
import io.github.sudoitir.openbroker.NodeSpec;
import io.github.sudoitir.openbroker.Plane;
import io.github.sudoitir.openbroker.Secret;
import io.github.sudoitir.openbroker.Status;
import io.github.sudoitir.openbroker.Timeouts;
import io.github.sudoitir.openbroker.TlsMaterial;
import io.github.sudoitir.openbroker.TlsProvider;
import io.github.sudoitir.openbroker.kafka.KafkaOptions;
import io.github.sudoitir.openbroker.kafka.security.BrokerHosts;
import io.github.sudoitir.openbroker.kafka.security.CredentialCallbackHandler;
import io.github.sudoitir.openbroker.kafka.security.TlsEngineFactory;
import io.github.sudoitir.openbroker.spi.DriverContext;
import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLEngine;
import javax.security.auth.callback.Callback;
import javax.security.auth.callback.NameCallback;
import javax.security.auth.callback.PasswordCallback;
import javax.security.auth.login.LoginException;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.common.errors.SslAuthenticationException;
import org.apache.kafka.common.security.JaasContext;
import org.apache.kafka.common.security.auth.SaslExtensions;
import org.apache.kafka.common.security.authenticator.LoginManager;
import org.apache.kafka.common.security.oauthbearer.OAuthBearerToken;
import org.apache.kafka.common.security.oauthbearer.OAuthBearerTokenCallback;
import org.apache.kafka.common.security.oauthbearer.internals.OAuthBearerRefreshingLogin;
import org.apache.kafka.common.security.oauthbearer.internals.OAuthBearerSaslClient;
import org.junit.jupiter.api.Test;

class KafkaClusterTest {

    private static ClusterSpec spec(Map<String, String> options, String... bootstrap) {
        return new ClusterSpec(
                List.of(),
                Arrays.stream(bootstrap)
                        .map(a -> Endpoint.of(Plane.DATA, KafkaOptions.PROTOCOL, a))
                        .toList(),
                options);
    }

    private static DriverContext context(ConnectOptions options) {
        return new DriverContext() {
            @Override
            public ConnectOptions options() {
                return options;
            }

            @Override
            public <T extends AutoCloseable> T shared(String key, Class<T> type, Supplier<T> factory) {
                return factory.get();
            }

            @Override
            public void evict(String key) {}
        };
    }

    private static KafkaCluster cluster(ClusterSpec spec, CredentialSource credentials, ConnectOptions options) {
        return new KafkaCluster(spec, credentials, context(options));
    }

    @Test
    void bootstrapServersAreTheDataEndpointsOfTheClusterAndItsNodes() {
        ClusterSpec spec = new ClusterSpec(
                List.of(new NodeSpec(
                        NodeId.of("a"), List.of(Endpoint.of(Plane.DATA, KafkaOptions.PROTOCOL, "node-a:9092")))),
                List.of(
                        Endpoint.of(Plane.DATA, KafkaOptions.PROTOCOL, "one:9092"),
                        Endpoint.of(Plane.MANAGEMENT, "jolokia", "http://ignored")),
                Map.of());

        try (KafkaCluster cluster = cluster(spec, CredentialSource.none(), ConnectOptions.defaults())) {
            assertThat(cluster.bootstrapServers()).isEqualTo("one:9092,node-a:9092");
        }
    }

    @Test
    void aClusterWithoutBootstrapServersIsRefusedBeforeAnythingIsSent() {
        try (KafkaCluster cluster = cluster(spec(Map.of()), CredentialSource.none(), ConnectOptions.defaults())) {
            assertThatThrownBy(cluster::bootstrapServers).isInstanceOfSatisfying(BrokerException.class, e -> {
                assertThat(e.status()).isEqualTo(Status.INVALID_ARGUMENT);
                assertThat(e.reason()).isEqualTo(ErrorReasons.ENDPOINT_NOT_FOUND);
            });
        }
    }

    @Test
    void plaintextClientsCarryNoLogin() {
        try (KafkaCluster cluster = cluster(
                spec(Map.of(KafkaOptions.CLIENT_ID, "console"), "one:9092"),
                CredentialSource.of(Credentials.usernamePassword("u", "p")),
                ConnectOptions.defaults())) {
            Map<String, Object> config = cluster.clientConfig(Plane.MANAGEMENT);

            assertThat(config)
                    .containsEntry("security.protocol", "PLAINTEXT")
                    .containsEntry("client.id", "console")
                    .doesNotContainKey("sasl.jaas.config");
        }
    }

    private static String nameFor(Map<String, Object> config, String mechanism) throws Exception {
        CredentialCallbackHandler handler = new CredentialCallbackHandler();
        handler.configure(config, mechanism, List.of());
        NameCallback name = new NameCallback("user");
        PasswordCallback password = new PasswordCallback("password", false);
        handler.handle(new Callback[] {name, password});
        return name.getName() + ":" + new String(password.getPassword());
    }

    @Test
    void saslAsksTheSourceForThePlanesOwnCredentialsAtEveryAuthentication() throws Exception {
        AtomicReference<String> rotating = new AtomicReference<>("s3cret");
        CredentialSource credentials = plane -> plane == Plane.MANAGEMENT
                ? Credentials.usernamePassword("admin", rotating.get())
                : Credentials.usernamePassword("app", "other");
        try (KafkaCluster cluster = cluster(
                spec(
                        Map.of(
                                KafkaOptions.SECURITY_PROTOCOL, KafkaOptions.SASL_PLAINTEXT,
                                KafkaOptions.SASL_MECHANISM, KafkaOptions.SCRAM_SHA_512),
                        "one:9092"),
                credentials,
                ConnectOptions.defaults())) {
            Map<String, Object> admin = cluster.clientConfig(Plane.MANAGEMENT);
            Map<String, Object> data = cluster.clientConfig(Plane.DATA);

            assertThat(admin)
                    .containsEntry("sasl.mechanism", "SCRAM-SHA-512")
                    .containsEntry("sasl.client.callback.handler.class", CredentialCallbackHandler.class);
            assertThat(admin.get("sasl.jaas.config").toString())
                    .doesNotContain("admin")
                    .doesNotContain("s3cret");
            assertThat(nameFor(admin, "SCRAM-SHA-512")).isEqualTo("admin:s3cret");
            assertThat(nameFor(data, "SCRAM-SHA-512")).isEqualTo("app:other");

            rotating.set("rotated");
            assertThat(nameFor(admin, "SCRAM-SHA-512")).isEqualTo("admin:rotated");
        }
    }

    @Test
    void aBearerTokenSourceLogsInThroughTheTokenHandler() throws Exception {
        Instant expires = Instant.now().plusSeconds(60);
        try (KafkaCluster cluster = cluster(
                spec(
                        Map.of(
                                KafkaOptions.SECURITY_PROTOCOL, KafkaOptions.SASL_SSL,
                                KafkaOptions.SASL_MECHANISM, KafkaOptions.OAUTHBEARER),
                        "one:9092"),
                CredentialSource.of(Credentials.bearerToken("tok3n", expires)),
                ConnectOptions.defaults())) {
            Map<String, Object> config = cluster.clientConfig(Plane.DATA);
            assertThat(config)
                    .containsEntry("sasl.login.callback.handler.class", CredentialCallbackHandler.class)
                    .containsEntry("sasl.client.callback.handler.class", CredentialCallbackHandler.class);

            CredentialCallbackHandler handler = new CredentialCallbackHandler();
            handler.configure(config, KafkaOptions.OAUTHBEARER, List.of());
            OAuthBearerTokenCallback callback = new OAuthBearerTokenCallback();
            handler.handle(new Callback[] {callback});
            assertThat(callback.token().value()).isEqualTo("tok3n");
            assertThat(callback.token().lifetimeMs()).isEqualTo(expires.toEpochMilli());
            assertThat(callback.token().toString()).doesNotContain("tok3n");
        }
    }

    private static KafkaCluster oauth(CredentialSource source) {
        return cluster(
                spec(
                        Map.of(
                                KafkaOptions.SECURITY_PROTOCOL, KafkaOptions.SASL_SSL,
                                KafkaOptions.SASL_MECHANISM, KafkaOptions.OAUTHBEARER),
                        "one:9092"),
                source,
                ConnectOptions.defaults());
    }

    private static LoginManager login(KafkaCluster cluster, Plane plane) throws LoginException {
        Map<String, Object> config = new HashMap<>(cluster.clientConfig(plane));
        config.putAll(new AdminClientConfig(config).values());
        return LoginManager.acquireLoginManager(
                JaasContext.loadClientContext(config),
                KafkaOptions.OAUTHBEARER,
                OAuthBearerRefreshingLogin.class,
                config);
    }

    private static List<String> tokens(LoginManager login) {
        return login.subject().getPrivateCredentials(OAuthBearerToken.class).stream()
                .map(OAuthBearerToken::value)
                .toList();
    }

    /** Kafka shares a login between the clients of a process whose configuration reads the same. */
    @Test
    void theTokenOfOneConnectionOrPlaneIsNeverUsedByAnother() throws Exception {
        Instant expires = Instant.now().plusSeconds(3600);
        try (KafkaCluster first = oauth(CredentialSource.of(Credentials.bearerToken("first", expires)));
                KafkaCluster second = oauth(plane -> Credentials.bearerToken("second-" + plane, expires))) {
            LoginManager one = login(first, Plane.DATA);
            LoginManager again = login(first, Plane.DATA);
            LoginManager data = login(second, Plane.DATA);
            LoginManager management = login(second, Plane.MANAGEMENT);
            try {
                assertThat(tokens(one)).containsExactly("first");
                assertThat(again).isSameAs(one);
                assertThat(tokens(data)).containsExactly("second-DATA");
                assertThat(tokens(management)).containsExactly("second-MANAGEMENT");
            } finally {
                List.of(one, again, data, management).forEach(LoginManager::release);
            }
        }
    }

    /** What the broker is sent is what the connection is told, not what the login holds. */
    @Test
    void whatGoesBesideATokenIsSentToTheBroker() throws Exception {
        Credentials token = new Credentials.BearerToken(
                Secret.of("tok3n"), Instant.now().plusSeconds(3600), Map.of("logicalCluster", "lkc-1"));
        CredentialCallbackHandler handler = new CredentialCallbackHandler();
        handler.configure(
                Map.of(CredentialCallbackHandler.CREDENTIALS, (Supplier<Credentials>) () -> token),
                KafkaOptions.OAUTHBEARER,
                List.of());

        byte[] sent = new OAuthBearerSaslClient(handler).evaluateChallenge(new byte[0]);

        assertThat(new String(sent, StandardCharsets.UTF_8))
                .contains("auth=Bearer tok3n")
                .contains("logicalCluster=lkc-1");
    }

    @Test
    void anExtensionKafkaWouldRefuseIsRefusedWhenTheClientIsConfigured() {
        for (Map<String, String> beside :
                List.of(Map.of("logical_cluster", "a"), Map.of("auth", "a"), Map.of("logicalCluster", ""))) {
            try (KafkaCluster cluster = oauth(CredentialSource.of(
                    new Credentials.BearerToken(Secret.of("t"), Instant.now().plusSeconds(3600), beside)))) {
                assertThatThrownBy(() -> cluster.clientConfig(Plane.DATA))
                        .isInstanceOf(BrokerException.class)
                        .hasMessageContaining("SASL extension");
            }
        }
    }

    /** A token without any still signs in. */
    @Test
    void whatGoesBesideATokenReachesKafkasLogin() throws Exception {
        Instant expires = Instant.now().plusSeconds(3600);
        Map<String, String> beside = Map.of("logicalCluster", "lkc-1", "identityPoolId", "pool-1");
        try (KafkaCluster with =
                        oauth(CredentialSource.of(new Credentials.BearerToken(Secret.of("with"), expires, beside)));
                KafkaCluster without = oauth(CredentialSource.of(Credentials.bearerToken("without", expires)))) {
            LoginManager one = login(with, Plane.DATA);
            LoginManager other = login(without, Plane.DATA);
            try {
                assertThat(extensions(one)).containsExactly(beside);
                assertThat(extensions(other)).containsExactly(Map.of());
            } finally {
                List.of(one, other).forEach(LoginManager::release);
            }
        }
    }

    private static List<Map<String, String>> extensions(LoginManager login) {
        return login.subject().getPublicCredentials(SaslExtensions.class).stream()
                .map(SaslExtensions::map)
                .toList();
    }

    /** Kafka adds the renewed token to a set, then removes the old one: equal tokens would leave none. */
    @Test
    void aTokenGivenOutTwiceStaysTwoCredentials() throws Exception {
        Credentials token = Credentials.bearerToken("same", Instant.now().plusSeconds(3600));
        CredentialCallbackHandler handler = new CredentialCallbackHandler();
        handler.configure(
                Map.of(CredentialCallbackHandler.CREDENTIALS, (Supplier<Credentials>) () -> token),
                KafkaOptions.OAUTHBEARER,
                List.of());
        OAuthBearerTokenCallback before = new OAuthBearerTokenCallback();
        OAuthBearerTokenCallback after = new OAuthBearerTokenCallback();
        handler.handle(new Callback[] {before, after});

        assertThat(after.token()).isNotEqualTo(before.token());
        assertThat(before.token()).isEqualTo(before.token()).hasSameHashCodeAs(before.token());
    }

    /** Kafka's renewal thread tries again after an IOException, and would end on anything else. */
    @Test
    void aSourceThatFailsWhileATokenIsRenewedFailsAsAnIoException() {
        CredentialCallbackHandler handler = new CredentialCallbackHandler();
        Supplier<Credentials> source = () -> {
            throw new IllegalStateException("the token endpoint is down");
        };
        handler.configure(Map.of(CredentialCallbackHandler.CREDENTIALS, source), KafkaOptions.OAUTHBEARER, List.of());

        assertThatThrownBy(() -> handler.handle(new Callback[] {new OAuthBearerTokenCallback()}))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("the token endpoint is down");
    }

    @Test
    void aPasswordWhereATokenIsNeededIsRefusedNamingTheForm() {
        try (KafkaCluster cluster = cluster(
                spec(
                        Map.of(
                                KafkaOptions.SECURITY_PROTOCOL, KafkaOptions.SASL_SSL,
                                KafkaOptions.SASL_MECHANISM, KafkaOptions.OAUTHBEARER),
                        "one:9092"),
                CredentialSource.of(Credentials.usernamePassword("u", "topsecret")),
                ConnectOptions.defaults())) {
            assertThatThrownBy(() -> cluster.clientConfig(Plane.MANAGEMENT))
                    .isInstanceOfSatisfying(BrokerException.class, e -> {
                        assertThat(e.status()).isEqualTo(Status.INVALID_ARGUMENT);
                        assertThat(e.getMessage()).contains("bearer token").doesNotContain("topsecret");
                    });
        }
    }

    @Test
    void theLoginNeverShowsInAPrintedConfig() {
        try (KafkaCluster cluster = cluster(
                spec(Map.of(KafkaOptions.SECURITY_PROTOCOL, KafkaOptions.SASL_PLAINTEXT), "one:9092"),
                CredentialSource.of(Credentials.usernamePassword("u", "s3cret")),
                ConnectOptions.defaults())) {
            assertThat(cluster.clientConfig(Plane.MANAGEMENT).toString()).doesNotContain("s3cret");
        }
    }

    @Test
    void saslWithoutAPasswordIsRefusedWithoutQuotingAnything() {
        try (KafkaCluster cluster = cluster(
                spec(Map.of(KafkaOptions.SECURITY_PROTOCOL, KafkaOptions.SASL_SSL), "one:9092"),
                CredentialSource.none(),
                ConnectOptions.defaults())) {
            assertThatThrownBy(() -> cluster.clientConfig(Plane.MANAGEMENT))
                    .isInstanceOfSatisfying(BrokerException.class, e -> {
                        assertThat(e.status()).isEqualTo(Status.INVALID_ARGUMENT);
                        assertThat(e.getMessage()).contains("user name and password");
                    });
        }
    }

    @Test
    void anUnknownSaslMechanismIsRefused() {
        try (KafkaCluster cluster = cluster(
                spec(
                        Map.of(
                                KafkaOptions.SECURITY_PROTOCOL,
                                KafkaOptions.SASL_PLAINTEXT,
                                KafkaOptions.SASL_MECHANISM,
                                "GSSAPI"),
                        "one:9092"),
                CredentialSource.of(Credentials.usernamePassword("u", "topsecret")),
                ConnectOptions.defaults())) {
            assertThatThrownBy(() -> cluster.clientConfig(Plane.MANAGEMENT))
                    .isInstanceOfSatisfying(BrokerException.class, e -> {
                        assertThat(e.status()).isEqualTo(Status.INVALID_ARGUMENT);
                        assertThat(e.getMessage()).contains("GSSAPI").doesNotContain("topsecret");
                    });
        }
    }

    @Test
    void tlsMaterialIsAskedForAtEveryNewConnectionAndTheHostNameIsAlwaysVerified() throws Exception {
        AtomicInteger asked = new AtomicInteger();
        SSLContext context = SSLContext.getDefault();
        TlsProvider provider = () -> {
            asked.incrementAndGet();
            return Optional.of(new TlsMaterial("m", context, false, List.of(), List.of()));
        };
        try (KafkaCluster cluster = cluster(
                spec(Map.of(KafkaOptions.SECURITY_PROTOCOL, KafkaOptions.SSL), "one:9092"),
                CredentialSource.none(),
                ConnectOptions.defaults().withTls(provider))) {
            Map<String, Object> config = cluster.clientConfig(Plane.MANAGEMENT);
            assertThat(config).containsEntry("ssl.engine.factory.class", TlsEngineFactory.class);

            TlsEngineFactory factory = new TlsEngineFactory();
            factory.configure(config);
            for (int connection = 1; connection <= 2; connection++) {
                SSLEngine engine = factory.createClientSslEngine("broker-1", 9093, "https");
                assertThat(engine.getUseClientMode()).isTrue();
                assertThat(engine.getSSLParameters().getEndpointIdentificationAlgorithm())
                        .as("verification stays on although the material says off")
                        .isEqualToIgnoringCase("https");
                assertThat(asked).hasValue(connection);
            }
            assertThat(factory.createClientSslEngine("broker-1", 9093, "")
                            .getSSLParameters()
                            .getEndpointIdentificationAlgorithm())
                    .isEqualToIgnoringCase("https");
        }
    }

    private static KafkaCluster limited(String protocol, String hosts, String server) {
        return cluster(
                spec(Map.of(KafkaOptions.SECURITY_PROTOCOL, protocol, KafkaOptions.BROKER_HOSTS, hosts), server),
                CredentialSource.none(),
                ConnectOptions.defaults());
    }

    @Test
    void aBrokerHostOutsideTheAllowedOnesGetsNoConnection() {
        try (KafkaCluster cluster =
                limited(KafkaOptions.SSL, "*.kafka.example.com, Other.example.com", "b-1.kafka.example.com:9092")) {
            TlsEngineFactory factory = new TlsEngineFactory();
            factory.configure(cluster.clientConfig(Plane.DATA));

            for (String allowed : List.of("b-1.kafka.example.com", "B-1.c2.Kafka.Example.com", "other.example.com")) {
                assertThat(factory.createClientSslEngine(allowed, 9093, "https"))
                        .isNotNull();
            }
            for (String refused : List.of(
                    "kafka.example.com",
                    ".kafka.example.com",
                    "evilkafka.example.com",
                    "b-1.kafka.example.com.evil.net",
                    "b-1.kafka.example.com.",
                    "x.other.example.com",
                    "10.0.0.1")) {
                assertThatThrownBy(() -> factory.createClientSslEngine(refused, 9093, "https"))
                        .as(refused)
                        .isInstanceOf(SslAuthenticationException.class)
                        .hasMessageContaining(refused);
            }
        }
    }

    /** Through Kafka's own client: the socket opens, and closes without a byte. */
    @Test
    void nothingIsSentToABrokerHostThatIsNotAllowed() throws Exception {
        try (ServerSocket broker = new ServerSocket(0, 5, InetAddress.getLoopbackAddress());
                KafkaCluster cluster = limited(KafkaOptions.SSL, "*.kafka.example.com", "b-1.kafka.example.com:9093")) {
            broker.setSoTimeout(20_000);
            Map<String, Object> config = new HashMap<>(cluster.clientConfig(Plane.MANAGEMENT));
            config.put("bootstrap.servers", "localhost:" + broker.getLocalPort());
            try (Admin admin = Admin.create(config)) {
                admin.describeCluster();
                try (Socket client = broker.accept()) {
                    client.setSoTimeout(20_000);
                    assertThat(client.getInputStream().read()).isEqualTo(-1);
                }
            }
        }
    }

    @Test
    void aClientOfAnAddressTheConnectionLeftGetsNoCredentials() {
        Map<String, String> sasl = Map.of(KafkaOptions.SECURITY_PROTOCOL, KafkaOptions.SASL_SSL);
        try (KafkaCluster cluster = cluster(
                spec(sasl, "one:9092"),
                plane -> Credentials.usernamePassword("app", UUID.randomUUID().toString()),
                ConnectOptions.defaults())) {
            Supplier<?> source = (Supplier<?>) cluster.clientConfig(Plane.DATA).get("openbroker.credentials");
            assertThat(source.get()).isInstanceOf(Credentials.UsernamePassword.class);

            cluster.reconfigure(spec(sasl, "one:9092", "two:9092"));
            assertThat(source.get()).as("its address is still one of them").isNotNull();

            cluster.reconfigure(spec(sasl, "two:9092"));
            assertThatThrownBy(source::get).isInstanceOf(BrokerException.class).hasMessageContaining("reconfigured");
        }
    }

    /** The cluster may have given a node's address, before its hosts were limited too. */
    @Test
    void aNodeAtAHostThatIsNotAllowedIsNoBootstrapServer() {
        ClusterSpec spec = new ClusterSpec(
                List.of(new NodeSpec(
                        NodeId.of("2"), List.of(Endpoint.of(Plane.DATA, KafkaOptions.PROTOCOL, "elsewhere.net:9093")))),
                List.of(Endpoint.of(Plane.DATA, KafkaOptions.PROTOCOL, "b-1.example.com:9093")),
                Map.of(KafkaOptions.SECURITY_PROTOCOL, KafkaOptions.SSL, KafkaOptions.BROKER_HOSTS, "*.example.com"));
        try (KafkaCluster cluster = cluster(spec, CredentialSource.none(), ConnectOptions.defaults())) {
            assertThat(cluster.bootstrapServers()).isEqualTo("b-1.example.com:9093");
        }
    }

    /** Asking may take seconds, and what comes back is for wherever the connection was in between. */
    @Test
    void aConnectionThatMovedThereAndBackWhileAskingGivesNoCredentials() {
        Map<String, String> sasl = Map.of(KafkaOptions.SECURITY_PROTOCOL, KafkaOptions.SASL_SSL);
        AtomicReference<Runnable> meanwhile = new AtomicReference<>(() -> {});
        try (KafkaCluster cluster = cluster(
                spec(sasl, "one:9092"),
                plane -> {
                    meanwhile.get().run();
                    return Credentials.usernamePassword("app", UUID.randomUUID().toString());
                },
                ConnectOptions.defaults())) {
            Supplier<?> source = (Supplier<?>) cluster.clientConfig(Plane.DATA).get("openbroker.credentials");
            meanwhile.set(() -> {
                cluster.reconfigure(spec(sasl, "two:9092"));
                cluster.reconfigure(spec(sasl, "one:9092"));
            });
            assertThatThrownBy(source::get).isInstanceOf(BrokerException.class);

            meanwhile.set(() -> {});
            assertThat(source.get()).isNotNull();
        }
    }

    @Test
    void allowedBrokerHostsNeedTlsAndNames() {
        try (KafkaCluster clear = limited(KafkaOptions.PLAINTEXT, "*.example.com", "one:9092");
                KafkaCluster blank = limited(KafkaOptions.SSL, " ", "one:9092");
                KafkaCluster outside = limited(KafkaOptions.SSL, "*.example.com", "one:9092");
                KafkaCluster wrong = limited(KafkaOptions.SSL, "*example.com", "one:9092")) {
            assertThatThrownBy(() -> blank.clientConfig(Plane.DATA)).isInstanceOf(BrokerException.class);
            assertThat(BrokerHosts.parse("a.".repeat(50_000) + "a").patterns()).hasSize(1);
            assertThatThrownBy(() -> outside.clientConfig(Plane.DATA))
                    .isInstanceOf(BrokerException.class)
                    .hasMessageContaining("one:9092 is not at one of broker.hosts");
            assertThatThrownBy(() -> clear.clientConfig(Plane.DATA))
                    .isInstanceOf(BrokerException.class)
                    .hasMessageContaining("needs a security protocol with TLS");
            assertThatThrownBy(() -> wrong.clientConfig(Plane.DATA))
                    .isInstanceOf(BrokerException.class)
                    .hasMessageContaining("*example.com");
        }
    }

    @Test
    void theCallTimeoutBecomesTheClientsRequestTimeout() {
        try (KafkaCluster cluster =
                cluster(spec(Map.of(), "one:9092"), CredentialSource.none(), ConnectOptions.defaults())) {
            assertThat(cluster.clientConfig(Plane.MANAGEMENT))
                    .containsEntry("request.timeout.ms", 10_000)
                    .containsEntry("default.api.timeout.ms", 10_000);
        }
    }

    /**
     * A three-second connect timeout is a TCP budget. Kafka also charges naming the broker and logging in to the
     * socket's setup, so a client given three seconds closes the socket in the middle of a slow reverse DNS or a
     * login that waits on a policy server, and then never reads an API version.
     */
    @Test
    void connectionSetupKeepsKafkasOwnFloorRatherThanTheTcpConnectBudget() {
        try (KafkaCluster cluster =
                cluster(spec(Map.of(), "one:9092"), CredentialSource.none(), ConnectOptions.defaults())) {
            assertThat(cluster.clientConfig(Plane.MANAGEMENT))
                    .containsEntry("socket.connection.setup.timeout.ms", 10_000);
            assertThat(cluster.connectionSetupTimeout()).isEqualTo(Duration.ofSeconds(10));
        }
    }

    @Test
    void aConnectTimeoutAboveTheFloorIsTheSetupBudget() {
        ConnectOptions patient =
                ConnectOptions.defaults().withTimeouts(Timeouts.fixed(Duration.ofSeconds(25), Duration.ofSeconds(30)));
        try (KafkaCluster cluster = cluster(spec(Map.of(), "one:9092"), CredentialSource.none(), patient)) {
            assertThat(cluster.clientConfig(Plane.MANAGEMENT))
                    .containsEntry("socket.connection.setup.timeout.ms", 25_000);
        }
    }

    @Test
    void theSetupFloorFollowsTheConnectionsOption() {
        try (KafkaCluster raised = cluster(
                        spec(Map.of(KafkaOptions.SETUP_GRACE, "PT30S"), "one:9092"),
                        CredentialSource.none(),
                        ConnectOptions.defaults());
                KafkaCluster lowered = cluster(
                        spec(Map.of(KafkaOptions.SETUP_GRACE, "PT1S"), "one:9092"),
                        CredentialSource.none(),
                        ConnectOptions.defaults())) {
            assertThat(raised.clientConfig(Plane.MANAGEMENT))
                    .containsEntry("socket.connection.setup.timeout.ms", 30_000);
            assertThat(lowered.clientConfig(Plane.MANAGEMENT))
                    .containsEntry("socket.connection.setup.timeout.ms", 3_000);
        }
    }

    @Test
    void aSetupFloorThatIsNotADurationIsRefused() {
        try (KafkaCluster cluster = cluster(
                spec(Map.of(KafkaOptions.SETUP_GRACE, "ten seconds"), "one:9092"),
                CredentialSource.none(),
                ConnectOptions.defaults())) {
            assertThatThrownBy(() -> cluster.clientConfig(Plane.MANAGEMENT))
                    .isInstanceOfSatisfying(BrokerException.class, e -> {
                        assertThat(e.reason()).isEqualTo(ErrorReasons.INVALID_ARGUMENT);
                        assertThat(e.getMessage()).contains(KafkaOptions.SETUP_GRACE);
                    });
        }
    }

    @Test
    void theNativeAdminViewIgnoresCloseAndKeepsWorking() throws IOException {
        // Something must accept connections, or the cluster is unreachable and no client is made.
        try (ServerSocket listening = new ServerSocket(0);
                KafkaCluster cluster = cluster(
                        spec(Map.of(), "localhost:" + listening.getLocalPort()),
                        CredentialSource.none(),
                        ConnectOptions.defaults())) {
            Admin view = cluster.nativeAdmin();

            view.close();

            assertThat(view.metrics()).isNotNull();
            assertThat(cluster.nativeAdmin().metrics()).isNotNull();
        }
    }

    @Test
    void theDeclaredNodesAreTheSpecsNodesElseOneForEachBootstrapServer() {
        ClusterSpec named = new ClusterSpec(
                List.of(new NodeSpec(
                        NodeId.of("7"), List.of(Endpoint.of(Plane.DATA, KafkaOptions.PROTOCOL, "a:9092")))),
                List.of(),
                Map.of());
        try (KafkaCluster cluster = cluster(named, CredentialSource.none(), ConnectOptions.defaults())) {
            assertThat(cluster.declaredNodes()).extracting(NodeSpec::id).containsExactly(NodeId.of("7"));
        }
        try (KafkaCluster cluster =
                cluster(spec(Map.of(), "x:9092", "y:9092"), CredentialSource.none(), ConnectOptions.defaults())) {
            assertThat(cluster.declaredNodes())
                    .extracting(n -> n.id().value())
                    .containsExactly("bootstrap-1", "bootstrap-2");
        }
    }

    @Test
    void noClientIsMadeForABootstrapPortNobodyListensOnSoItCannotRetryAndLog() throws IOException {
        int closed;
        try (ServerSocket probe = new ServerSocket(0)) {
            closed = probe.getLocalPort();
        }
        AtomicInteger made = new AtomicInteger();
        try (KafkaCluster cluster = new KafkaCluster(
                spec(Map.of(), "127.0.0.1:" + closed),
                CredentialSource.none(),
                context(ConnectOptions.defaults()),
                config -> {
                    made.incrementAndGet();
                    return Admin.create(config);
                })) {
            assertThatThrownBy(() -> cluster.nativeAdmin().metrics())
                    .isInstanceOfSatisfying(
                            BrokerException.class,
                            e -> assertThat(e.info().metadata()).containsEntry("kafka.reach_failure", "refused"));
        }

        assertThat(made).hasValue(0);
    }

    @Test
    void aClientBacksOffBetweenAttemptsToABrokerItCannotConnectTo() throws IOException {
        try (ServerSocket listening = new ServerSocket(0);
                KafkaCluster cluster = cluster(
                        spec(Map.of(), "localhost:" + listening.getLocalPort()),
                        CredentialSource.none(),
                        ConnectOptions.defaults())) {
            Map<String, Object> config = cluster.clientConfig(Plane.MANAGEMENT);

            assertThat(config)
                    .containsEntry("reconnect.backoff.ms", 200L)
                    .containsEntry("reconnect.backoff.max.ms", 2000L);
        }
    }
}
