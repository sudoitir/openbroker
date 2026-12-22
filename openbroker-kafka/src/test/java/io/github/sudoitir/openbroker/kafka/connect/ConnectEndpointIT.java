package io.github.sudoitir.openbroker.kafka.connect;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;

import com.sun.net.httpserver.HttpServer;
import io.github.sudoitir.openbroker.BrokerDrivers;
import io.github.sudoitir.openbroker.BrokerException;
import io.github.sudoitir.openbroker.ClusterConnection;
import io.github.sudoitir.openbroker.ConnectOptions;
import io.github.sudoitir.openbroker.ConnectRequest;
import io.github.sudoitir.openbroker.CredentialSource;
import io.github.sudoitir.openbroker.Dispatch;
import io.github.sudoitir.openbroker.ErrorReasons;
import io.github.sudoitir.openbroker.Status;
import io.github.sudoitir.openbroker.access.Assessment;
import io.github.sudoitir.openbroker.kafka.KafkaDriver;
import io.github.sudoitir.openbroker.kafka.KafkaOptions;
import io.github.sudoitir.openbroker.kafka.KafkaTestCluster;
import io.github.sudoitir.openbroker.kafka.internal.http.CappedHttp;
import io.github.sudoitir.openbroker.operation.Precondition;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiFunction;
import java.util.logging.Handler;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * How the catalog reads a Connect endpoint's answers, against a stub that says what a worker would not say on
 * demand: another cluster's id, a refusal, a rebalance, a server error. The stub is a stand-in for those answers
 * only; {@link KafkaConnectIT} runs the real worker.
 */
class ConnectEndpointIT {

    private static final String PASSWORD = "hunter2";

    private record Answer(int status, String body) {}

    private static KafkaTestCluster kafka;
    private static BrokerDrivers drivers;
    private static HttpServer server;
    private static volatile BiFunction<String, String, Answer> script = (method, path) -> new Answer(200, "{}");
    private static volatile String lastBody = "";
    private static final List<String> authorizations = new CopyOnWriteArrayList<>();

    @BeforeAll
    static void start() throws IOException {
        kafka = KafkaTestCluster.shared();
        drivers = BrokerDrivers.load();
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", exchange -> {
            String header = exchange.getRequestHeaders().getFirst("Authorization");
            if (header != null) {
                authorizations.add(header);
            }
            lastBody = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
            String path = exchange.getRequestURI().getPath()
                    + (exchange.getRequestURI().getQuery() == null
                            ? ""
                            : "?" + exchange.getRequestURI().getQuery());
            Answer answer = script.apply(exchange.getRequestMethod(), path);
            byte[] body = answer.body().getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().add("Content-Type", "application/json");
            exchange.sendResponseHeaders(answer.status(), body.length == 0 ? -1 : body.length);
            if (body.length > 0) {
                exchange.getResponseBody().write(body);
            }
            exchange.close();
        });
        server.start();
    }

    @AfterAll
    static void stop() {
        server.stop(0);
        drivers.close();
    }

    private static ClusterConnection connectionWith(Map<String, String> options) {
        return drivers.connect(new ConnectRequest(
                KafkaDriver.SYSTEM,
                kafka.spec().withOptions(options),
                CredentialSource.none(),
                ConnectOptions.defaults()));
    }

    private static ClusterConnection connection(Map<String, String> extra) {
        Map<String, String> options = new HashMap<>(extra);
        options.put(
                KafkaOptions.CONNECT_URL,
                "http://127.0.0.1:" + server.getAddress().getPort());
        return drivers.connect(new ConnectRequest(
                KafkaDriver.SYSTEM,
                kafka.spec().withOptions(options),
                CredentialSource.none(),
                ConnectOptions.defaults()));
    }

    private static ConnectCatalog catalog(ClusterConnection connection) {
        return connection.unwrap(ConnectCatalog.class).orElseThrow();
    }

    private static BrokerException failure(Runnable call) {
        Throwable thrown = catchThrowable(call::run);
        assertThat(thrown).isInstanceOf(BrokerException.class);
        return (BrokerException) thrown;
    }

    @Test
    void aWorkerOfAnotherKafkaClusterIsUnavailable() {
        script = (method, path) -> new Answer(200, "{\"version\":\"4.4.0\",\"kafka_cluster_id\":\"someone-elses\"}");
        try (ClusterConnection connection = connection(Map.of())) {
            Assessment assessment = catalog(connection).capability();
            assertThat(assessment.status()).isEqualTo(Assessment.Status.UNAVAILABLE);
            assertThat(assessment.reason()).contains("someone-elses");
        }
    }

    @Test
    void aRefusedCredentialIsUnavailableWithItsRemedyAndAServerErrorIsUnknown() {
        script = (method, path) -> new Answer(401, "{\"error_code\":401,\"message\":\"no\"}");
        try (ClusterConnection connection = connection(Map.of())) {
            Assessment refused = catalog(connection).capability();
            assertThat(refused.status()).isEqualTo(Assessment.Status.UNAVAILABLE);
            assertThat(refused.remedy()).isPresent();
        }
        script = (method, path) -> new Answer(503, "{}");
        try (ClusterConnection connection = connection(Map.of())) {
            assertThat(catalog(connection).capability().status()).isEqualTo(Assessment.Status.UNKNOWN);
        }
    }

    @Test
    void theCredentialIsSentAndNeverComesBackInAMessage() {
        authorizations.clear();
        script = (method, path) ->
                new Answer(403, "{\"error_code\":403,\"message\":\"user ops with " + PASSWORD + " may not\"}");
        try (ClusterConnection connection = connection(Map.of(KafkaOptions.CONNECT_CREDENTIALS, "ops:" + PASSWORD))) {
            BrokerException e = failure(() -> catalog(connection).connectors(10));
            assertThat(e.status()).isEqualTo(Status.PERMISSION_DENIED);
            assertThat(e.getMessage()).doesNotContain(PASSWORD);
        }
        String expected =
                "Basic " + Base64.getEncoder().encodeToString(("ops:" + PASSWORD).getBytes(StandardCharsets.UTF_8));
        assertThat(authorizations).contains(expected);
    }

    @Test
    void connectsStatusesMapToTheSdksFailures() {
        try (ClusterConnection connection = connection(Map.of())) {
            ConnectCatalog catalog = catalog(connection);
            script = (method, path) -> new Answer(401, "{\"message\":\"x\"}");
            assertThat(failure(() -> catalog.connectors(5)).status()).isEqualTo(Status.UNAUTHENTICATED);
            script = (method, path) -> new Answer(500, "{\"message\":\"boom\"}");
            BrokerException server = failure(() -> catalog.connectors(5));
            assertThat(server.status()).isEqualTo(Status.UNAVAILABLE);
            script = (method, path) -> new Answer(200, "not json");
            assertThat(failure(() -> catalog.connectors(5)).status()).isEqualTo(Status.INTERNAL);
        }
    }

    private static Answer running(String method, String path) {
        return switch (path) {
            case "/connectors/c/config" ->
                new Answer(200, "{\"connector.class\":\"p.Sink\",\"topics\":\"t\",\"name\":\"c\",\"x.pin\":\"1234\"}");
            case "/connectors/c/status" ->
                new Answer(
                        200,
                        "{\"name\":\"c\",\"connector\":{\"state\":\"RUNNING\",\"worker_id\":\"w\"},\"tasks\":[],\"type\":\"sink\"}");
            // The plugin types x.pin as a password only when it is asked about a connector in secure mode.
            case "/connector-plugins/p.Sink/config/validate" ->
                new Answer(
                        200,
                        "{\"name\":\"p.Sink\",\"error_count\":0,\"configs\":[{\"definition\":{\"name\":\"x.pin\",\"type\":\""
                                + (lastBody.contains("\"mode\":\"secure\"") ? "PASSWORD" : "STRING")
                                + "\"},\"value\":{\"name\":\"x.pin\",\"errors\":[]}}]}");
            case "/connector-plugins" ->
                new Answer(200, "[{\"class\":\"p.Sink\",\"type\":\"sink\",\"version\":\"1\"}]");
            default -> new Answer(200, "[]");
        };
    }

    @Test
    void anUpdateIsNotRefusedAsStaleWhenTheMergedSettingsAreTypedDifferently() {
        try (ClusterConnection connection = connection(Map.of())) {
            ConnectCatalog catalog = catalog(connection);
            script = (method, path) -> running(method, path);
            ConfigEdit edit = ConfigEdit.set(Map.of("mode", "secure"));
            ConnectorPreview preview = catalog.previewUpdate("c", edit);
            assertThat(preview.valid()).isTrue();
            // The preview's etag is the one a read of the connector shows, whatever the merged settings are typed as.
            assertThat(preview.preview().etag())
                    .isEqualTo(catalog.connector("c").etag());
            assertThat(catalog.update(
                                    "c",
                                    edit,
                                    Precondition.ifMatch(preview.preview().etag()))
                            .name())
                    .isEqualTo("c");
        }
    }

    @Test
    void aTraceIsScrubbedOfTheEndpointCredentialToo() {
        script = (method, path) -> path.equals("/connectors/c/status")
                ? new Answer(
                        200,
                        "{\"name\":\"c\",\"connector\":{\"state\":\"FAILED\",\"worker_id\":\"w\",\"trace\":\"auth failed for ops:"
                                + PASSWORD
                                + "\"},\"tasks\":[{\"id\":0,\"state\":\"FAILED\",\"worker_id\":\"w\",\"trace\":\"login "
                                + PASSWORD + " refused\"}],\"type\":\"sink\"}")
                : running(method, path);
        try (ClusterConnection connection = connection(Map.of(KafkaOptions.CONNECT_CREDENTIALS, "ops:" + PASSWORD))) {
            Connector connector = catalog(connection).connector("c");
            assertThat(connector.trace()).isPresent();
            assertThat(connector.trace().get().text()).doesNotContain(PASSWORD);
            assertThat(connector.tasks().get(0).trace().orElseThrow().text()).doesNotContain(PASSWORD);
            assertThat(connector.toString()).doesNotContain(PASSWORD);
        }
    }

    @Test
    void aRedirectIsRefusedAndNotFollowed() {
        script = (method, path) -> new Answer(302, "{}");
        try (ClusterConnection connection = connection(Map.of())) {
            BrokerException e = failure(() -> catalog(connection).connectors(5));
            assertThat(e.status()).isEqualTo(Status.FAILED_PRECONDITION);
            assertThat(e.info().reason()).isEqualTo(ErrorReasons.ENDPOINT_NOT_FOUND);
        }
    }

    @Test
    void aRebalanceIsUnavailableAndRetryableWhileAServerErrorOnAWriteIsInDoubt() {
        try (ClusterConnection connection = connection(Map.of())) {
            ConnectCatalog catalog = catalog(connection);
            script = (method, path) -> method.equals("PUT") && path.equals("/connectors/c/config")
                    ? new Answer(
                            409,
                            "{\"error_code\":409,\"message\":\"Cannot complete request momentarily due to stale configuration\"}")
                    : running(method, path);
            BrokerException rebalancing =
                    failure(() -> catalog.update("c", ConfigEdit.set(Map.of("topics", "u")), Precondition.none()));
            assertThat(rebalancing.status()).isEqualTo(Status.UNAVAILABLE);
            assertThat(rebalancing.info().metadata()).containsEntry("connect.rebalancing", "true");
            assertThat(rebalancing.dispatch()).isEqualTo(Dispatch.REJECTED);

            script = (method, path) -> method.equals("PUT") && path.equals("/connectors/c/config")
                    ? new Answer(500, "{\"error_code\":500,\"message\":\"boom\"}")
                    : running(method, path);
            BrokerException inDoubt =
                    failure(() -> catalog.update("c", ConfigEdit.set(Map.of("topics", "u")), Precondition.none()));
            assertThat(inDoubt.status()).isEqualTo(Status.UNAVAILABLE);
            assertThat(inDoubt.dispatch()).isEqualTo(Dispatch.IN_DOUBT);
        }
    }

    @Test
    void aReadWaitsOutTheRebalanceItsOwnChangeStartedAndAWriteIsSentOnce() {
        Answer rebalance = new Answer(
                500,
                "{\"error_code\":500,\"message\":\"Request cannot be completed because a rebalance is expected\"}");
        AtomicInteger writes = new AtomicInteger();
        AtomicInteger refusals = new AtomicInteger();
        script = (method, path) -> {
            if (method.equals("PUT") && path.equals("/connectors/c/config")) {
                writes.incrementAndGet();
                return new Answer(200, "{}");
            }
            boolean changed = writes.get() > 0 && path.equals("/connectors/c/config");
            return changed && refusals.getAndIncrement() < 3 ? rebalance : running(method, path);
        };
        try (ClusterConnection connection = connection(Map.of())) {
            Connector updated =
                    catalog(connection).update("c", ConfigEdit.set(Map.of("topics", "u")), Precondition.none());
            assertThat(updated.name()).isEqualTo("c");
            assertThat(refusals.get())
                    .as("three refusals and the read that worked")
                    .isGreaterThanOrEqualTo(4);
            assertThat(writes).hasValue(1);

            script = (method, path) -> {
                if (method.equals("PUT") && path.equals("/connectors/c/config")) {
                    writes.incrementAndGet();
                    return rebalance;
                }
                return running(method, path);
            };
            BrokerException refused = failure(
                    () -> catalog(connection).update("c", ConfigEdit.set(Map.of("topics", "u")), Precondition.none()));
            assertThat(refused.info().metadata()).containsEntry("connect.rebalancing", "true");
            assertThat(writes).hasValue(2);
        }
    }

    @Test
    void anInvalidConfigurationIsAnInvalidArgumentWithConnectsMessage() {
        try (ClusterConnection connection = connection(Map.of())) {
            ConnectCatalog catalog = catalog(connection);
            script = (method, path) -> method.equals("POST") && path.equals("/connectors")
                    ? new Answer(400, "{\"error_code\":400,\"message\":\"Connector configuration is invalid\"}")
                    : running(method, path).status() == 200 && path.equals("/connectors/c/config")
                            ? new Answer(404, "{\"error_code\":404,\"message\":\"Connector c not found\"}")
                            : running(method, path);
            BrokerException e =
                    failure(() -> catalog.create("c", Map.of("connector.class", "p.Sink"), Precondition.none()));
            assertThat(e.status()).isEqualTo(Status.INVALID_ARGUMENT);
            assertThat(e.info().reason()).isEqualTo(ErrorReasons.INVALID_ARGUMENT);
            assertThat(e.getMessage()).contains("invalid");
        }
    }

    private static final String TYPED = "typed-secret-value-9f3";

    /** A worker with connector c, whose validation (PUT) answers as {@code validate} says. */
    private static BiFunction<String, String, Answer> withValidate(Answer validate) {
        return (method, path) ->
                path.equals("/connector-plugins/p.Sink/config/validate") ? validate : running(method, path);
    }

    /** Validation that fails, echoing the request's value, only for a request that carries {@code value}. */
    private static BiFunction<String, String, Answer> failingWhenCarrying(String value, Answer failure) {
        return (method, path) -> path.equals("/connector-plugins/p.Sink/config/validate")
                ? (lastBody.contains(value)
                        ? failure
                        : new Answer(200, "{\"name\":\"p.Sink\",\"error_count\":0,\"configs\":[]}"))
                : running(method, path);
    }

    private static List<String> capturedLog(Runnable call) {
        List<String> lines = new ArrayList<>();
        Logger logger = Logger.getLogger(CappedHttp.class.getName());
        Handler handler = new Handler() {
            @Override
            public void publish(LogRecord record) {
                lines.add(record.getMessage());
            }

            @Override
            public void flush() {
                // A captured line is already in the list.
            }

            @Override
            public void close() {
                // The test removes the handler.
            }
        };
        logger.addHandler(handler);
        try {
            call.run();
        } finally {
            logger.removeHandler(handler);
        }
        return lines;
    }

    @Test
    void aFailedValidationNeverEchoesAValueOfTheRequestInTheMessageOrTheLog() {
        // The plugin types x.other as a password; no word in its name says so, so only the request's values tell.
        script = failingWhenCarrying(
                TYPED,
                new Answer(500, "{\"error_code\":500,\"message\":\"cannot validate x.other=" + TYPED + " now\"}"));
        try (ClusterConnection connection = connection(Map.of())) {
            ConnectCatalog catalog = catalog(connection);
            List<BrokerException> failures = new ArrayList<>();
            List<String> lines = capturedLog(() ->
                    failures.add(failure(() -> catalog.previewUpdate("c", ConfigEdit.set(Map.of("x.other", TYPED))))));
            assertThat(failures.get(0).getMessage()).doesNotContain(TYPED);
            assertThat(lines).isNotEmpty().noneMatch(line -> line.contains(TYPED));
        }
        script = failingWhenCarrying(
                TYPED, new Answer(400, "{\"error_code\":400,\"message\":\"bad value " + TYPED + " for x.other\"}"));
        try (ClusterConnection connection = connection(Map.of())) {
            ConnectCatalog catalog = catalog(connection);
            BrokerException e = failure(() -> catalog.previewUpdate("c", ConfigEdit.set(Map.of("x.other", TYPED))));
            assertThat(e.getMessage()).doesNotContain(TYPED);
        }
    }

    @Test
    void aReadFailsWhenThePluginCannotBeAskedItsTypesRatherThanTreatingSecretsAsPlain() {
        script = withValidate(new Answer(500, "{\"error_code\":500,\"message\":\"boom\"}"));
        try (ClusterConnection connection = connection(Map.of())) {
            BrokerException e = failure(() -> catalog(connection).connector("c"));
            assertThat(e.status()).isEqualTo(Status.UNAVAILABLE);
            assertThat(e.getMessage()).doesNotContain("1234");
        }
    }

    private static final String ORPHAN_CONFIG =
            "{\"connector.class\":\"gone.Sink\",\"topics\":\"t\",\"name\":\"o\",\"x.secret\":\"orphan-value-77\"}";

    /** A worker where connector o's plugin is gone: it is not in the plugin list and validation answers 400. */
    private static Answer withOrphan(String method, String path) {
        return switch (path) {
            case "/connectors?expand=status&expand=info" ->
                new Answer(
                        200,
                        "{\"c\":{\"info\":{\"name\":\"c\",\"config\":{\"connector.class\":\"p.Sink\",\"name\":\"c\",\"topics\":\"t\"},\"type\":\"sink\"},"
                                + "\"status\":{\"name\":\"c\",\"connector\":{\"state\":\"RUNNING\",\"worker_id\":\"w\"},\"tasks\":[],\"type\":\"sink\"}},"
                                + "\"o\":{\"info\":{\"name\":\"o\",\"config\":" + ORPHAN_CONFIG + ",\"type\":\"sink\"},"
                                + "\"status\":{\"name\":\"o\",\"connector\":{\"state\":\"FAILED\",\"worker_id\":\"w\",\"trace\":\"no plugin gone.Sink\"},\"tasks\":[],\"type\":\"sink\"}}}");
            case "/connectors/o/config" -> new Answer(200, ORPHAN_CONFIG);
            case "/connectors/o/status" ->
                new Answer(
                        200,
                        "{\"name\":\"o\",\"connector\":{\"state\":\"FAILED\",\"worker_id\":\"w\"},\"tasks\":[],\"type\":\"sink\"}");
            case "/connector-plugins/gone.Sink/config/validate" ->
                new Answer(
                        400,
                        "{\"error_code\":400,\"message\":\"Failed to find any class that implements Connector and which name matches gone.Sink\"}");
            default -> running(method, path);
        };
    }

    @Test
    void anOrphanedConnectorWhosePluginIsGoneIsReadAndRemovedWithTheNameRuleAndHidesNoOther() {
        script = ConnectEndpointIT::withOrphan;
        try (ClusterConnection connection = connection(Map.of())) {
            ConnectCatalog catalog = catalog(connection);
            Connectors all = catalog.connectors(10);
            assertThat(all.items()).extracting(Connector::name).containsExactly("o", "c");
            assertThat(all.items().get(0).config()).containsEntry("x.secret", new ConfigValue.Masked());
            Connector orphan = catalog.connector("o");
            assertThat(orphan.state()).isEqualTo(ConnectorState.FAILED);
            assertThat(orphan.config()).containsEntry("x.secret", new ConfigValue.Masked());
            assertThat(orphan.toString()).doesNotContain("orphan-value-77");
            assertThat(catalog.previewDelete("o").valid()).isTrue();
            assertThat(catalog.previewControl("o", new ConnectorControl.Pause()).valid())
                    .isTrue();
            catalog.delete("o", Precondition.none());
        }
    }

    @Test
    void aChangeToAConnectorWhosePluginIsGoneIsRefusedAsInvalidWithoutALeak() {
        script = ConnectEndpointIT::withOrphan;
        try (ClusterConnection connection = connection(Map.of())) {
            ConnectCatalog catalog = catalog(connection);
            BrokerException update =
                    failure(() -> catalog.previewUpdate("o", ConfigEdit.set(Map.of("x.secret", TYPED))));
            assertThat(update.status()).isEqualTo(Status.INVALID_ARGUMENT);
            assertThat(update.getMessage()).contains("no plugin gone.Sink").doesNotContain(TYPED);
            BrokerException create = failure(
                    () -> catalog.previewCreate("n", Map.of("connector.class", "gone.Sink", "x.secret", TYPED)));
            assertThat(create.status()).isEqualTo(Status.INVALID_ARGUMENT);
            assertThat(create.getMessage()).doesNotContain(TYPED);
        }
    }

    @Test
    void aMalformedEndpointIsUnavailableWithARemedyNotUnknown() {
        for (Map<String, String> options : List.of(
                Map.of(KafkaOptions.CONNECT_URL, "ftp://connect.example:8083"),
                Map.of(KafkaOptions.CONNECT_URL, "http://user:pw@connect.example:8083"),
                Map.of(
                        KafkaOptions.CONNECT_URL,
                        "http://127.0.0.1:" + server.getAddress().getPort(),
                        KafkaOptions.CONNECT_CREDENTIALS,
                        "nocolon"))) {
            try (ClusterConnection connection = connectionWith(options)) {
                Assessment assessment = catalog(connection).capability();
                assertThat(assessment.status()).as(options.toString()).isEqualTo(Assessment.Status.UNAVAILABLE);
                assertThat(assessment.remedy()).isPresent();
                assertThat(assessment.reason()).doesNotContain("pw@");
            }
        }
    }

    @Test
    void aWriteThatWasAcceptedIsNeverReportedAsNotSentWhenTheReadBackFails() {
        AtomicBoolean written = new AtomicBoolean();
        script = (method, path) -> {
            if (method.equals("PUT") && path.equals("/connectors/c/config")) {
                written.set(true);
                return new Answer(200, "{}");
            }
            return written.get() && path.equals("/connectors/c/config")
                    ? new Answer(404, "{\"error_code\":404,\"message\":\"Connector c not found\"}")
                    : running(method, path);
        };
        try (ClusterConnection connection = connection(Map.of())) {
            BrokerException e = failure(
                    () -> catalog(connection).update("c", ConfigEdit.set(Map.of("topics", "u")), Precondition.none()));
            assertThat(e.dispatch()).isEqualTo(Dispatch.IN_DOUBT);
        }
    }

    @Test
    void aReadBackThatCatchesUpWithinAMomentIsReturned() {
        AtomicBoolean written = new AtomicBoolean();
        AtomicInteger misses = new AtomicInteger();
        script = (method, path) -> {
            if (method.equals("PUT") && path.equals("/connectors/c/config")) {
                written.set(true);
                return new Answer(200, "{}");
            }
            return written.get() && path.equals("/connectors/c/config") && misses.getAndIncrement() < 2
                    ? new Answer(404, "{\"error_code\":404,\"message\":\"Connector c not found\"}")
                    : running(method, path);
        };
        try (ClusterConnection connection = connection(Map.of())) {
            assertThat(catalog(connection)
                            .update("c", ConfigEdit.set(Map.of("topics", "u")), Precondition.none())
                            .name())
                    .isEqualTo("c");
        }
    }

    @Test
    void aCreateConflictIsAlreadyExistsOnlyWhenTheNameIsThere() {
        AtomicBoolean posted = new AtomicBoolean();
        script = (method, path) -> {
            if (method.equals("POST") && path.equals("/connectors")) {
                posted.set(true);
                return new Answer(409, "{\"error_code\":409,\"message\":\"Cannot complete request momentarily\"}");
            }
            return path.equals("/connectors/c/config") && !posted.get()
                    ? new Answer(404, "{\"error_code\":404,\"message\":\"Connector c not found\"}")
                    : path.equals("/connectors/c/config")
                            ? new Answer(404, "{\"error_code\":404,\"message\":\"Connector c not found\"}")
                            : running(method, path);
        };
        try (ClusterConnection connection = connection(Map.of())) {
            BrokerException e = failure(() -> catalog(connection)
                    .create("c", Map.of("connector.class", "p.Sink", "topics", "t"), Precondition.none()));
            assertThat(e.status()).isEqualTo(Status.UNAVAILABLE);
            assertThat(e.info().metadata()).containsEntry("connect.rebalancing", "true");
        }
        AtomicBoolean posted2 = new AtomicBoolean();
        script = (method, path) -> {
            if (method.equals("POST") && path.equals("/connectors")) {
                posted2.set(true);
                return new Answer(409, "{\"error_code\":409,\"message\":\"Connector c already exists\"}");
            }
            return path.equals("/connectors/c/config") && !posted2.get()
                    ? new Answer(404, "{\"error_code\":404,\"message\":\"Connector c not found\"}")
                    : running(method, path);
        };
        try (ClusterConnection connection = connection(Map.of())) {
            BrokerException e = failure(() -> catalog(connection)
                    .create("c", Map.of("connector.class", "p.Sink", "topics", "t"), Precondition.none()));
            assertThat(e.status()).isEqualTo(Status.ALREADY_EXISTS);
        }
    }

    @Test
    void anEditedSecretIsAlwaysChangedNeverComparedWithTheCurrentValue() {
        script = withValidate(
                new Answer(
                        200,
                        "{\"name\":\"p.Sink\",\"error_count\":0,\"configs\":[{\"definition\":{\"name\":\"x.pin\",\"type\":\"PASSWORD\"},\"value\":{\"name\":\"x.pin\",\"errors\":[]}}]}"));
        try (ClusterConnection connection = connection(Map.of())) {
            // x.pin is 1234 now; setting it to the same value must read exactly as setting it to another.
            for (String value : List.of("1234", "9999")) {
                ConnectorPreview preview =
                        catalog(connection).previewUpdate("c", ConfigEdit.set(Map.of("x.pin", value)));
                assertThat(preview.changes()).singleElement().satisfies(change -> {
                    assertThat(change.kind()).isEqualTo(ConfigChange.Kind.CHANGED);
                    assertThat(change.before()).contains(new ConfigValue.Masked());
                    assertThat(change.after()).contains(new ConfigValue.Masked());
                });
            }
        }
    }

    private static final String PIN = "pin-value-5";

    private static final String TYPED_PIN =
            "{\"name\":\"x\",\"error_count\":0,\"configs\":[{\"definition\":{\"name\":\"x.pin\",\"type\":\"PASSWORD\"},\"value\":{\"name\":\"x.pin\",\"errors\":[]}}]}";

    private static String rawFor(String connectorClass) {
        return "{\"connector.class\":\"" + connectorClass + "\",\"topics\":\"t\",\"name\":\"a\",\"x.pin\":\"" + PIN
                + "\",\"ssl.keystore.key\":\"keystore-material-3\",\"key.converter\":\"json\"}";
    }

    /** A worker with connector a, whose class is given as {@code given}, the plugin list and the validations as given. */
    private static BiFunction<String, String, Answer> workerOf(
            String given, Answer plugins, Map<String, Answer> validations) {
        return (method, path) -> switch (path) {
            case "/connectors/a/config" -> new Answer(200, rawFor(given));
            case "/connectors/a/status" ->
                new Answer(
                        200,
                        "{\"name\":\"a\",\"connector\":{\"state\":\"RUNNING\",\"worker_id\":\"w\"},\"tasks\":[],\"type\":\"sink\"}");
            case "/connector-plugins" -> plugins;
            default ->
                path.startsWith("/connector-plugins/")
                        ? validations.getOrDefault(
                                path, new Answer(404, "{\"error_code\":404,\"message\":\"unexpected " + path + "\"}"))
                        : new Answer(200, "[]");
        };
    }

    private static Answer pluginList(String... classes) {
        List<String> items = new ArrayList<>();
        for (String name : classes) {
            items.add("{\"class\":\"" + name + "\",\"type\":\"sink\",\"version\":\"1\"}");
        }
        return new Answer(200, "[" + String.join(",", items) + "]");
    }

    private static Answer noSuchPlugin(String given) {
        return new Answer(
                400,
                "{\"error_code\":400,\"message\":\"Failed to find any class that implements Connector and which name matches "
                        + given + "\"}");
    }

    @Test
    void aConnectorGivenByAnyNameConnectAcceptsIsTypedByThePluginItNames() {
        for (String given : List.of("x.AliasSinkConnector", "AliasSinkConnector", "AliasSink")) {
            // Only the full class's validation is served, so a match by the list is what finds the typing.
            script = workerOf(
                    given,
                    pluginList("x.AliasSinkConnector"),
                    Map.of("/connector-plugins/x.AliasSinkConnector/config/validate", new Answer(200, TYPED_PIN)));
            try (ClusterConnection connection = connection(Map.of())) {
                ConnectCatalog catalog = catalog(connection);
                Connector connector = catalog.connector("a");
                assertThat(connector.config()).as(given).containsEntry("x.pin", new ConfigValue.Masked());
                assertThat(connector.toString()).doesNotContain(PIN);
                ConnectorPreview preview = catalog.previewUpdate("a", ConfigEdit.set(Map.of("topics", "u")));
                assertThat(preview.valid()).as(given).isTrue();
                assertThat(preview.toString()).doesNotContain(PIN);
            }
        }
    }

    @Test
    void anAliasTwoPluginsShareIsNotResolvedToEitherAndAChangeIsRefused() {
        script = workerOf(
                "DupSink",
                pluginList("x.a.DupSinkConnector", "x.b.DupSinkConnector"),
                Map.of(
                        "/connector-plugins/x.a.DupSinkConnector/config/validate", new Answer(200, TYPED_PIN),
                        "/connector-plugins/x.b.DupSinkConnector/config/validate", new Answer(200, TYPED_PIN),
                        "/connector-plugins/DupSink/config/validate", noSuchPlugin("DupSink")));
        try (ClusterConnection connection = connection(Map.of())) {
            ConnectCatalog catalog = catalog(connection);
            // Read with the conservative rule, because Connect itself would not resolve the alias.
            assertThat(catalog.connector("a").config())
                    .containsEntry("x.pin", new ConfigValue.Masked())
                    .containsEntry("ssl.keystore.key", new ConfigValue.Masked())
                    .containsEntry("key.converter", new ConfigValue.Plain("json"));
            BrokerException e = failure(() -> catalog.previewUpdate("a", ConfigEdit.set(Map.of("topics", "u"))));
            assertThat(e.status()).isEqualTo(Status.INVALID_ARGUMENT);
        }
    }

    @Test
    void aPluginTheListOmitsIsStillTypedByAskingValidationWithTheClassAsGiven() {
        script = workerOf(
                "x.Hidden",
                pluginList(),
                Map.of("/connector-plugins/x.Hidden/config/validate", new Answer(200, TYPED_PIN)));
        try (ClusterConnection connection = connection(Map.of())) {
            ConnectCatalog catalog = catalog(connection);
            assertThat(catalog.connector("a").config()).containsEntry("x.pin", new ConfigValue.Masked());
            assertThat(catalog.previewUpdate("a", ConfigEdit.set(Map.of("topics", "u")))
                            .valid())
                    .isTrue();
        }
    }

    @Test
    void aPluginListThatFailsDoesNotFailOpen() {
        Answer broken = new Answer(500, "{\"error_code\":500,\"message\":\"boom\"}");
        script = workerOf(
                "x.Hidden", broken, Map.of("/connector-plugins/x.Hidden/config/validate", new Answer(200, TYPED_PIN)));
        try (ClusterConnection connection = connection(Map.of())) {
            assertThat(catalog(connection).connector("a").config()).containsEntry("x.pin", new ConfigValue.Masked());
        }
        script = workerOf("x.Hidden", broken, Map.of("/connector-plugins/x.Hidden/config/validate", broken));
        try (ClusterConnection connection = connection(Map.of())) {
            BrokerException e = failure(() -> catalog(connection).connector("a"));
            assertThat(e.status()).isEqualTo(Status.UNAVAILABLE);
            assertThat(e.getMessage()).doesNotContain(PIN);
        }
    }

    @Test
    void aValidationFailureThatDoesNotNameTheClassFailsClosed() {
        script = workerOf(
                "x.Hidden",
                pluginList(),
                Map.of(
                        "/connector-plugins/x.Hidden/config/validate",
                        new Answer(400, "{\"error_code\":400,\"message\":\"Invalid configuration\"}")));
        try (ClusterConnection connection = connection(Map.of())) {
            BrokerException e = failure(() -> catalog(connection).connector("a"));
            assertThat(e.status()).isEqualTo(Status.INVALID_ARGUMENT);
            assertThat(e.getMessage()).doesNotContain(PIN);
        }
    }

    @Test
    void aPluginConnectDefinitelyDoesNotHaveIsReadWithTheConservativeRule() {
        script = workerOf(
                "gone.Sink",
                pluginList(),
                Map.of("/connector-plugins/gone.Sink/config/validate", noSuchPlugin("gone.Sink")));
        try (ClusterConnection connection = connection(Map.of())) {
            Connector connector = catalog(connection).connector("a");
            assertThat(connector.config())
                    .containsEntry("x.pin", new ConfigValue.Masked())
                    .containsEntry("ssl.keystore.key", new ConfigValue.Masked());
            assertThat(connector.toString()).doesNotContain(PIN);
        }
    }

    @Test
    void aWorkerThatAnswersAMissingPluginWith500NamingTheClassIsReadWithTheConservativeRule() {
        script = workerOf(
                "gone.Sink",
                pluginList(),
                Map.of(
                        "/connector-plugins/gone.Sink/config/validate",
                        new Answer(
                                500,
                                "{\"error_code\":500,\"message\":\"BadRequestException: Failed to find any class that implements Connector and which name matches gone.Sink, available connectors are: []\"}")));
        try (ClusterConnection connection = connection(Map.of())) {
            assertThat(catalog(connection).connector("a").config()).containsEntry("x.pin", new ConfigValue.Masked());
        }
    }

    @Test
    void aListedPluginWhoseValidationFailsIsNeverReadAsMissing() {
        String listed = "x.ListedSinkConnector";
        String path = "/connector-plugins/" + listed + "/config/validate";
        List<Answer> failures = List.of(
                new Answer(404, "{\"error_code\":404,\"message\":\"no route\"}"),
                new Answer(400, "{\"error_code\":400,\"message\":\"bad request for " + listed + "\"}"),
                new Answer(409, "{\"error_code\":409,\"message\":\"rebalancing " + listed + "\"}"),
                new Answer(
                        500,
                        "{\"error_code\":500,\"message\":\"Failed to find any class that implements Connector and which name matches "
                                + listed + "\"}"));
        for (Answer failure : failures) {
            script = workerOf(listed, pluginList(listed), Map.of(path, failure));
            try (ClusterConnection connection = connection(Map.of())) {
                BrokerException e = failure(() -> catalog(connection).connector("a"));
                assertThat(e.getMessage()).as(String.valueOf(failure.status())).doesNotContain(PIN);
                assertThat(e.status())
                        .as(String.valueOf(failure.status()))
                        .isIn(Status.UNAVAILABLE, Status.NOT_FOUND, Status.INVALID_ARGUMENT);
            }
        }
    }

    @Test
    void anUnreadablePluginListNeverMakesAPluginMissing() {
        Answer broken = new Answer(500, "{\"error_code\":500,\"message\":\"boom\"}");
        script = workerOf(
                "gone.Sink", broken, Map.of("/connector-plugins/gone.Sink/config/validate", noSuchPlugin("gone.Sink")));
        try (ClusterConnection connection = connection(Map.of())) {
            BrokerException e = failure(() -> catalog(connection).connector("a"));
            assertThat(e.getMessage()).doesNotContain(PIN);
        }
    }
}
