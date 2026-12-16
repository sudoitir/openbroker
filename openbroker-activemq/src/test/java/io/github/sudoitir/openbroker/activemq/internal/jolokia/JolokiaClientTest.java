package io.github.sudoitir.openbroker.activemq.internal.jolokia;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowableOfType;
import static org.assertj.core.api.Assertions.tuple;

import io.github.sudoitir.openbroker.BrokerException;
import io.github.sudoitir.openbroker.CallInfo;
import io.github.sudoitir.openbroker.CallInterceptor;
import io.github.sudoitir.openbroker.Credentials;
import io.github.sudoitir.openbroker.Deadline;
import io.github.sudoitir.openbroker.Dispatch;
import io.github.sudoitir.openbroker.ErrorReasons;
import io.github.sudoitir.openbroker.NodeId;
import io.github.sudoitir.openbroker.Permit;
import io.github.sudoitir.openbroker.Plane;
import io.github.sudoitir.openbroker.Status;
import io.github.sudoitir.openbroker.Timeouts;
import io.github.sudoitir.openbroker.activemq.ActiveMqRemedies;
import io.github.sudoitir.openbroker.activemq.JolokiaRequest;
import io.github.sudoitir.openbroker.activemq.JolokiaResponse;
import java.io.IOException;
import java.net.Authenticator;
import java.net.ConnectException;
import java.net.CookieHandler;
import java.net.ProxySelector;
import java.net.URI;
import java.net.UnknownHostException;
import java.net.http.HttpClient;
import java.net.http.HttpConnectTimeoutException;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.HttpTimeoutException;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.stream.IntStream;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLParameters;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

class JolokiaClientTest {

    private static final NodeId NODE = NodeId.of("node-1");
    private static final String BROKER = "org.apache.activemq:type=Broker,brokerName=localhost";
    private static final Clock CLOCK = Clock.systemUTC();
    private static final String SEARCH = """
            {\"request\":{\"mbean\":\"org.apache.activemq:brokerName=*,type=Broker\",\"type\":\"search\"},\"value\":[\"org.apache.activemq:type=Broker,brokerName=localhost\"],\"status\":200,\"timestamp\":1797442461}\
            """;
    private static final String MISSING = """
            {\"request\":{\"type\":\"read\"},\"error_type\":\"javax.management.InstanceNotFoundException\",\".error\":true,\"error\":\"gone\",\"status\":404}\
            """;
    private static final String ORIGIN_REFUSED = """
            {\"error_type\":\"java.lang.Exception\",\".error\":true,\"error\":\"Origin null is not allowed to call this agent\",\"status\":403}\
            """;
    private static final String MIXED = """
            [{"value":{"Slave":false},"status":200,"timestamp":1797442467},\
            {"error_type":"javax.management.InstanceNotFoundException","error":"gone","status":404}]\
            """;
    private static final String DOUBLE_ENCODED = """
            {"value":"[{\\"name\\":\\"q1\\"}]","status":200,"timestamp":1797442467}\
            """;

    private final FixtureServer server = new FixtureServer();
    private final BrokerNames names = new BrokerNames();
    private final List<CallInfo> admitted = new ArrayList<>();

    @AfterEach
    void stop() {
        server.close();
    }

    private JolokiaClient client() {
        return client(HttpClient.newHttpClient(), server.endpoint(), 1 << 20);
    }

    private JolokiaClient client(HttpClient http, URI endpoint, long maxResponseBytes) {
        CallInterceptor recording = call -> {
            admitted.add(call);
            return Permit.unlimited();
        };
        return new JolokiaClient(
                http,
                endpoint,
                NODE,
                () -> Credentials.usernamePassword("admin", "s3cret"),
                JsonMapper.builder().build(),
                names,
                recording,
                CLOCK,
                Timeouts.fixed(Duration.ofSeconds(2), Duration.ofSeconds(5)),
                maxResponseBytes);
    }

    private static Deadline deadline() {
        return Deadline.after(Duration.ofSeconds(5), CLOCK);
    }

    private BrokerException failure(Runnable call) {
        return catchThrowableOfType(BrokerException.class, call::run);
    }

    @Test
    void aRequestIsOnePostWithPreemptiveBasicAuthJsonAndAnOrigin() {
        server.json(SEARCH);
        JolokiaClient client = client();

        client.search(MBeans.BROKER_SEARCH_PATTERN, deadline());

        FixtureServer.Received sent = server.received().getFirst();
        assertThat(sent.method()).isEqualTo("POST");
        assertThat(sent.headers().get("Authorization"))
                .containsExactly("Basic " + Base64.getEncoder().encodeToString("admin:s3cret".getBytes()));
        assertThat(sent.headers().get("Content-type")).containsExactly("application/json");
        assertThat(sent.headers().get("Origin")).containsExactly(client.origin());
        assertThat(client.origin())
                .isEqualTo("http://127.0.0.1:" + server.endpoint().getPort());
        assertThat(sent.body()).contains("\"type\":\"search\"");
    }

    @Test
    void everyRequestIsAdmittedAndABatchCostsOnePermitPerFiftyOperations() {
        server.json(SEARCH).respond(200, Map.of("Content-Type", "application/json"), "[]");
        JolokiaClient client = client();

        client.single(JolokiaRequest.search("x:*"), deadline(), Optional.empty());
        client.batch(
                IntStream.range(0, 120)
                        .mapToObj(i -> JolokiaRequest.read("x", "QueueSize"))
                        .toList(),
                deadline(),
                Optional.empty());

        assertThat(admitted)
                .extracting(CallInfo::operation, CallInfo::cost, CallInfo::plane)
                .containsExactly(tuple("single", 1, Plane.MANAGEMENT), tuple("batch", 3, Plane.MANAGEMENT));
    }

    @Test
    void resolvesTheBrokerNameOnceAndSharesIt() {
        server.json(SEARCH);

        assertThat(client().brokerName(deadline())).isEqualTo(BROKER);
        assertThat(client().brokerName(deadline())).isEqualTo(BROKER);
        assertThat(server.received()).hasSize(1);
    }

    @Test
    void anEmptySearchMeansThisIsNotClassic() {
        server.json("{\"value\":[],\"status\":200}");

        BrokerException e = failure(() -> client().brokerName(deadline()));

        assertThat(e.status()).isEqualTo(Status.FAILED_PRECONDITION);
        assertThat(e.reason()).isEqualTo(ErrorReasons.UNEXPECTED_SYSTEM);
    }

    @Test
    void aStringValueIsParsedASecondTime() {
        server.json(DOUBLE_ENCODED);
        JolokiaClient client = client();

        JolokiaResponse response = client.single(JolokiaRequest.exec("x", "list()"), deadline(), Optional.empty());
        JsonNode parsed = client.parsed(response);

        assertThat(parsed.get(0).get("name").asString()).isEqualTo("q1");
    }

    @Test
    void aBatchKeepsAFailedEntryApartFromTheOthers() {
        server.json(MIXED);

        List<JolokiaResponse> responses = client().batch(
                        List.of(JolokiaRequest.read("b", "Slave"), JolokiaRequest.read("bad", "X")),
                        deadline(),
                        Optional.empty());

        assertThat(responses).hasSize(2);
        assertThat(responses.get(0).ok()).isTrue();
        assertThat(responses.get(0).value().get("Slave").asBoolean()).isFalse();
        assertThat(responses.get(1).ok()).isFalse();
        assertThat(responses.get(1).status()).isEqualTo(404);
    }

    @Test
    void aBatchAnsweredWithAnObjectIsNotSilentlyEmpty() {
        server.json("{\"value\":1,\"status\":200}");

        BrokerException e =
                failure(() -> client().batch(List.of(JolokiaRequest.read("b", "X")), deadline(), Optional.empty()));

        assertThat(e.reason()).isEqualTo(ErrorReasons.BAD_RESPONSE);
    }

    @Test
    void anOriginRefusedInTheBodyOfATwoHundredIsAPermissionFailureWithTheRemedy() {
        server.json(ORIGIN_REFUSED);
        JolokiaClient client = client();

        BrokerException e = failure(() -> client.single(JolokiaRequest.search("x:*"), deadline(), Optional.empty()));

        assertThat(e.status()).isEqualTo(Status.PERMISSION_DENIED);
        assertThat(e.reason()).isEqualTo(ErrorReasons.CREDENTIALS_REJECTED);
        assertThat(e.dispatch()).isEqualTo(Dispatch.REJECTED);
        assertThat(JolokiaErrors.remedy(e)).contains(ActiveMqRemedies.jolokiaOrigin(client.origin()));
    }

    @Test
    void anOriginRefusalAnswersABatchWithOneObjectAndIsStillRecognised() {
        server.json(ORIGIN_REFUSED);

        BrokerException e =
                failure(() -> client().batch(List.of(JolokiaRequest.read("b", "X")), deadline(), Optional.empty()));

        assertThat(JolokiaErrors.remedy(e)).isPresent();
        assertThat(e.info().metadata()).containsEntry(JolokiaErrors.REMEDY, JolokiaErrors.ORIGIN_NOT_ALLOWED);
    }

    @Test
    void unauthorizedNamesTheWebCredentialsRemedy() {
        server.respond(401, Map.of("WWW-Authenticate", "Basic realm=\"ActiveMQRealm\""), "");

        BrokerException e = failure(() -> client().search("x:*", deadline()));

        assertThat(e.status()).isEqualTo(Status.UNAUTHENTICATED);
        assertThat(e.reason()).isEqualTo(ErrorReasons.CREDENTIALS_REJECTED);
        assertThat(e.info().metadata()).containsEntry(ErrorReasons.PLANE, Plane.MANAGEMENT.name());
        assertThat(e.getMessage()).contains("ActiveMQRealm");
        assertThat(JolokiaErrors.remedy(e)).contains(ActiveMqRemedies.WEB_CREDENTIALS);
    }

    @Test
    void forbiddenNamesTheAdminRoleRemedy() {
        server.respond(403, Map.of("Content-Type", "text/html"), "<html>Error 403</html>");

        BrokerException e = failure(() -> client().search("x:*", deadline()));

        assertThat(e.status()).isEqualTo(Status.PERMISSION_DENIED);
        assertThat(JolokiaErrors.remedy(e)).contains(ActiveMqRemedies.JOLOKIA_ADMIN_ROLE);
    }

    @Test
    void notFoundIsTheWrongPath() {
        server.respond(404, Map.of(), "");

        assertThat(failure(() -> client().search("x:*", deadline())).reason())
                .isEqualTo(ErrorReasons.ENDPOINT_NOT_FOUND);
    }

    @Test
    void aRedirectIsNeverFollowed() {
        server.respond(302, Map.of("Location", "/admin/login"), "");

        BrokerException e = failure(() -> client().search("x:*", deadline()));

        assertThat(e.reason()).isEqualTo(ErrorReasons.ENDPOINT_NOT_FOUND);
        assertThat(server.received()).hasSize(1);
    }

    @Test
    void anHtmlPageOnTwoHundredNamesTheConsole() {
        server.respond(200, Map.of("Content-Type", "text/html"), "<html><body>Login</body></html>");

        BrokerException e = failure(() -> client().search("x:*", deadline()));

        assertThat(e.reason()).isEqualTo(ErrorReasons.BAD_RESPONSE);
        assertThat(e.getMessage()).contains("/api/jolokia");
    }

    @Test
    void anAnswerOverTheLimitIsRefusedRatherThanRead() {
        server.json(DOUBLE_ENCODED);

        BrokerException e = failure(() -> client(HttpClient.newHttpClient(), server.endpoint(), 16)
                .single(JolokiaRequest.exec("x", "list()"), deadline(), Optional.empty()));

        assertThat(e.status()).isEqualTo(Status.RESOURCE_EXHAUSTED);
    }

    @Test
    void anExpiredDeadlineSendsNothing() {
        BrokerException e = failure(() ->
                client().single(JolokiaRequest.search("x:*"), Deadline.after(Duration.ZERO, CLOCK), Optional.empty()));

        assertThat(e.status()).isEqualTo(Status.DEADLINE_EXCEEDED);
        assertThat(e.dispatch()).isEqualTo(Dispatch.NOT_SENT);
        assertThat(server.received()).isEmpty();
    }

    @Test
    void aBrokerThatReportsItsMBeanMissingIsResolvedAgain() {
        server.json(SEARCH).json(MISSING).json(SEARCH);
        JolokiaClient client = client();

        assertThat(client.readBrokerAttributes(deadline(), "Slave").ok()).isFalse();
        assertThat(names.get(server.endpoint())).isNull();

        assertThat(client.brokerName(deadline())).isEqualTo(BROKER);
        assertThat(server.received()).hasSize(3);
    }

    @Test
    void aFailureOfAnotherMBeanKeepsTheBrokerName() {
        server.json(SEARCH).json(MISSING);
        JolokiaClient client = client();
        client.brokerName(deadline());

        client.single(
                JolokiaRequest.read(BROKER + ",destinationType=Queue,destinationName=gone", "QueueSize"),
                deadline(),
                Optional.empty());

        assertThat(names.get(server.endpoint())).isEqualTo(BROKER);
    }

    @Test
    void theBrokersRefusalsAreClassified() {
        JolokiaResponse selector =
                new JolokiaResponse(500, null, "foo = = bar", "jakarta.jms.InvalidSelectorException", null);
        JolokiaResponse retry = new JolokiaResponse(
                500, null, "Retry of message is only possible on Dead Letter Queues!", "java.lang.Exception", null);
        JolokiaResponse policy =
                new JolokiaResponse(403, null, "Operation not allowed", "java.lang.SecurityException", null);

        assertThat(JolokiaErrors.refusal(NODE, selector, "x").reason()).isEqualTo(ErrorReasons.INVALID_FILTER);
        assertThat(JolokiaErrors.refusal(NODE, retry, "x").status()).isEqualTo(Status.FAILED_PRECONDITION);
        assertThat(JolokiaErrors.remedy(JolokiaErrors.refusal(NODE, policy, "x")))
                .contains(ActiveMqRemedies.JOLOKIA_OPERATIONS);
    }

    @Test
    void objectNamesAreComparedByTheirKeysNotTheirText() {
        String registered = BROKER + ",destinationType=Queue,destinationName=q1";
        String canonical =
                "org.apache.activemq:brokerName=localhost,destinationName=q1,destinationType=Queue,type=Broker";

        assertThat(MBeans.same(registered, canonical)).isTrue();
        assertThat(MBeans.same(registered, canonical.replace("q1", "q2"))).isFalse();
        assertThat(MBeans.keys("d:a=\"x,y\",b=2")).containsEntry("a", "\"x,y\"").containsEntry("b", "2");
    }

    @Test
    void onlyPlainDestinationNamesAreWrittenIntoAnObjectName() {
        assertThat(MBeans.plain("tck.orders-1_a")).isTrue();
        assertThat(MBeans.plain("a:b")).isFalse();
        assertThat(MBeans.plain("a*b")).isFalse();
        assertThatThrownBy(() -> MBeans.queue(BROKER, "a=b")).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void aRequestToStringWithholdsItsArguments() {
        assertThat(JolokiaRequest.exec("m", "op", "secret").toString()).doesNotContain("secret");
    }

    private BrokerException transportFailure(IOException cause) {
        URI endpoint = URI.create("http://broker-1:8161/api/jolokia");
        names.put(endpoint, BROKER);
        BrokerException e = failure(() -> client(new FailingHttpClient(cause), endpoint, 1 << 20)
                .single(JolokiaRequest.search("x:*"), deadline(), Optional.empty()));
        assertThat(names.get(endpoint))
                .as("a transport failure forgets the broker name")
                .isNull();
        assertThat(e.status()).isEqualTo(Status.UNAVAILABLE);
        return e;
    }

    @Test
    void aReadTimeoutSaysTheBrokerAcceptedTheConnectionButDidNotAnswer() {
        BrokerException e = transportFailure(new HttpTimeoutException("request timed out"));

        assertThat(e.getMessage()).contains("broker-1:8161").contains("did not answer within the read timeout");
        assertThat(e.dispatch()).isEqualTo(Dispatch.IN_DOUBT);
    }

    @Test
    void aConnectTimeoutSaysNothingAcceptedTheConnection() {
        BrokerException e = transportFailure(new HttpConnectTimeoutException("HTTP connect timed out"));

        assertThat(e.getMessage()).contains("broker-1:8161").contains("did not accept the connection");
        assertThat(e.dispatch()).isEqualTo(Dispatch.NOT_SENT);
    }

    @Test
    void aRefusedConnectionSaysNothingIsListening() {
        BrokerException e = transportFailure(new ConnectException("Connection refused"));

        assertThat(e.getMessage()).contains("nothing is listening at broker-1:8161");
        assertThat(e.dispatch()).isEqualTo(Dispatch.NOT_SENT);
    }

    @Test
    void anUnresolvableHostSaysTheNameDoesNotResolve() {
        BrokerException e = transportFailure(new UnknownHostException("broker-1"));

        assertThat(e.getMessage()).contains("broker-1:8161").contains("does not resolve");
    }

    @Test
    void anyOtherTransportFailureKeepsTheRootCause() {
        BrokerException e = transportFailure(new IOException("HTTP/1.1 header parser received no bytes"));

        assertThat(e.getMessage()).contains("broker-1:8161").contains("header parser received no bytes");
        assertThat(e.dispatch()).isEqualTo(Dispatch.IN_DOUBT);
    }

    @Test
    void credentialsNeverReachTheMessage() {
        server.respond(401, Map.of(), "");

        assertThatThrownBy(() -> client().search("x:*", deadline()))
                .isInstanceOf(BrokerException.class)
                .satisfies(e -> assertThat(e.toString()).doesNotContain("s3cret"));
    }

    /** An HTTP client whose every send fails with one I/O error. */
    private static final class FailingHttpClient extends HttpClient {

        private final IOException failure;

        FailingHttpClient(IOException failure) {
            this.failure = failure;
        }

        @Override
        public <T> HttpResponse<T> send(HttpRequest request, HttpResponse.BodyHandler<T> handler) throws IOException {
            throw failure;
        }

        @Override
        public <T> CompletableFuture<HttpResponse<T>> sendAsync(
                HttpRequest request, HttpResponse.BodyHandler<T> handler) {
            return CompletableFuture.failedFuture(failure);
        }

        @Override
        public <T> CompletableFuture<HttpResponse<T>> sendAsync(
                HttpRequest request, HttpResponse.BodyHandler<T> handler, HttpResponse.PushPromiseHandler<T> push) {
            return CompletableFuture.failedFuture(failure);
        }

        @Override
        public Optional<CookieHandler> cookieHandler() {
            return Optional.empty();
        }

        @Override
        public Optional<Duration> connectTimeout() {
            return Optional.empty();
        }

        @Override
        public Redirect followRedirects() {
            return Redirect.NEVER;
        }

        @Override
        public Optional<ProxySelector> proxy() {
            return Optional.empty();
        }

        @Override
        public SSLContext sslContext() {
            return null;
        }

        @Override
        public SSLParameters sslParameters() {
            return new SSLParameters();
        }

        @Override
        public Optional<Authenticator> authenticator() {
            return Optional.empty();
        }

        @Override
        public Version version() {
            return Version.HTTP_1_1;
        }

        @Override
        public Optional<Executor> executor() {
            return Optional.empty();
        }
    }
}
