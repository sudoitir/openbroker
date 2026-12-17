package io.github.sudoitir.openbroker.kafka.connect;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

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
import java.util.function.BiFunction;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * How the catalog reads a Connect endpoint's answers, against a stub that says what a worker would not say on
 * demand: another cluster's id, a refusal, a rebalance, a server error. The stub is a stand-in for those answers
 * only; {@link KafkaConnectIT} runs the real worker.
 */
class ConnectEndpointIT {

    private static final String PASSWORD = "stub-endpoint-password";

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
        List<BrokerException> caught = new ArrayList<>();
        assertThatThrownBy(call::run).isInstanceOfSatisfying(BrokerException.class, caught::add);
        return caught.get(0);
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
}
