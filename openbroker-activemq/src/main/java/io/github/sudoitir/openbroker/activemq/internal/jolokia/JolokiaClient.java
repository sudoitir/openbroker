package io.github.sudoitir.openbroker.activemq.internal.jolokia;

import io.github.sudoitir.openbroker.BrokerException;
import io.github.sudoitir.openbroker.CallInfo;
import io.github.sudoitir.openbroker.CallInterceptor;
import io.github.sudoitir.openbroker.Credentials;
import io.github.sudoitir.openbroker.Credentials.UsernamePassword;
import io.github.sudoitir.openbroker.Deadline;
import io.github.sudoitir.openbroker.Dispatch;
import io.github.sudoitir.openbroker.NodeId;
import io.github.sudoitir.openbroker.Outcome;
import io.github.sudoitir.openbroker.Permit;
import io.github.sudoitir.openbroker.Plane;
import io.github.sudoitir.openbroker.Timeouts;
import io.github.sudoitir.openbroker.activemq.JolokiaRequest;
import io.github.sudoitir.openbroker.activemq.JolokiaResponse;
import io.github.sudoitir.openbroker.activemq.internal.Refusals;
import io.github.sudoitir.openbroker.model.ResourceId;
import io.github.sudoitir.openbroker.support.Deadlines;
import java.io.IOException;
import java.io.InputStream;
import java.net.ConnectException;
import java.net.URI;
import java.net.UnknownHostException;
import java.net.http.HttpClient;
import java.net.http.HttpConnectTimeoutException;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.HttpTimeoutException;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Optional;
import java.util.function.Supplier;
import javax.net.ssl.SSLException;
import org.jspecify.annotations.Nullable;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

/**
 * A Jolokia client bound to one node's management endpoint. Every call is one HTTP POST; {@link
 * #batch} sends a JSON array, so a read of many attributes costs one request per node. Each request
 * asks the caller's {@link CallInterceptor} for a permit first, at one permit per request and one per
 * {@value #OPERATIONS_PER_PERMIT} operations in a batch, so batching never exceeds a rate limit.
 */
public final class JolokiaClient {

    /** Operations one permit covers in a batch. */
    public static final int OPERATIONS_PER_PERMIT = 50;

    private final HttpClient http;
    private final URI endpoint;
    private final NodeId node;
    private final Supplier<Credentials> credentials;
    private final ObjectMapper mapper;
    private final BrokerNames brokerNames;
    private final CallInterceptor interceptor;
    private final Clock clock;
    private final Timeouts timeouts;
    private final long maxResponseBytes;
    private final String origin;

    public JolokiaClient(
            HttpClient http,
            URI endpoint,
            NodeId node,
            Supplier<Credentials> credentials,
            ObjectMapper mapper,
            BrokerNames brokerNames,
            CallInterceptor interceptor,
            Clock clock,
            Timeouts timeouts,
            long maxResponseBytes) {
        this.http = http;
        this.endpoint = endpoint;
        this.node = node;
        this.credentials = credentials;
        this.mapper = mapper;
        this.brokerNames = brokerNames;
        this.interceptor = interceptor;
        this.clock = clock;
        this.timeouts = timeouts;
        this.maxResponseBytes = maxResponseBytes;
        this.origin = originOf(endpoint);
    }

    /** The origin sent with every request: Jolokia refuses a request that has none. */
    public String origin() {
        return origin;
    }

    static String originOf(URI endpoint) {
        return endpoint.getScheme() + "://" + endpoint.getHost()
                + (endpoint.getPort() < 0 ? "" : ":" + endpoint.getPort());
    }

    @Override
    public String toString() {
        return "JolokiaClient[" + node + " at " + origin + "]";
    }

    public URI endpoint() {
        return endpoint;
    }

    public NodeId node() {
        return node;
    }

    public ObjectMapper mapper() {
        return mapper;
    }

    /** Sends a batch; the result is aligned with {@code requests}. */
    public List<JolokiaResponse> batch(List<JolokiaRequest> requests, Deadline deadline, Optional<ResourceId> target) {
        JsonNode body = post(requests, permits(requests.size()), "batch", deadline, target, true);
        if (body == null || !body.isArray()) {
            throw JolokiaErrors.badResponse(node, JolokiaErrors.BAD_RESPONSE_MESSAGE, null);
        }
        List<JolokiaResponse> entries = new ArrayList<>();
        body.forEach(e -> entries.add(toResponse(e)));
        return entries;
    }

    public JolokiaResponse single(JolokiaRequest request, Deadline deadline, Optional<ResourceId> target) {
        JsonNode body = post(request, 1, "single", deadline, target, false);
        if (body == null || !body.isObject()) {
            throw JolokiaErrors.badResponse(node, JolokiaErrors.BAD_RESPONSE_MESSAGE, null);
        }
        return toResponse(body);
    }

    /** The value of one batch entry, parsed again when it is a JSON string; throws if the entry failed. */
    public @Nullable JsonNode parsed(JolokiaResponse entry) {
        if (!entry.ok()) {
            throw JolokiaErrors.badResponse(node, "Batch entry failed: " + entry.failure(), null);
        }
        return entry.valueParsed(mapper);
    }

    /** MBean names matching a JMX pattern. */
    public List<String> search(String pattern, Deadline deadline) {
        JolokiaResponse response = single(JolokiaRequest.search(pattern), deadline, Optional.empty());
        if (!response.ok() || response.value() == null || !response.value().isArray()) {
            return List.of();
        }
        List<String> names = new ArrayList<>();
        response.value().forEach(n -> names.add(n.asString()));
        return names;
    }

    /**
     * The broker's top-level MBean name, resolved once with a {@code search} and shared across clients
     * of the same endpoint.
     */
    public String brokerName(Deadline deadline) {
        String cached = brokerNames.get(endpoint);
        if (cached != null) {
            return cached;
        }
        List<String> matches = search(MBeans.BROKER_SEARCH_PATTERN, deadline);
        if (matches.isEmpty()) {
            throw JolokiaErrors.notClassic(node);
        }
        String name = matches.getFirst();
        brokerNames.put(endpoint, name);
        return name;
    }

    /** A call on the broker MBean; a broker that says the MBean is gone is resolved again next time. */
    public JolokiaResponse onBroker(JolokiaRequest request, Deadline deadline, Optional<ResourceId> target) {
        JolokiaResponse response = single(request, deadline, target);
        if (!response.ok()
                && response.errorType() != null
                && response.errorType().contains(JolokiaErrors.MBEAN_ABSENT)) {
            brokerNames.forget(endpoint);
        }
        return response;
    }

    /**
     * Several attribute reads of the broker MBean in one request, so a node costs one request and one permit
     * however many it reads. Each answer stands alone: one that fails does not fail the others. The answers
     * are aligned with {@code attributeSets}. A broker that says the MBean is gone is resolved again next time.
     */
    public List<JolokiaResponse> readBrokerAttributeSets(Deadline deadline, String[]... attributeSets) {
        String broker = brokerName(deadline);
        List<JolokiaRequest> requests = new ArrayList<>();
        for (String[] attributes : attributeSets) {
            requests.add(JolokiaRequest.read(broker, attributes));
        }
        List<JolokiaResponse> entries = batch(requests, deadline, Optional.empty());
        if (entries.size() != requests.size()) {
            throw JolokiaErrors.badResponse(node, JolokiaErrors.BAD_RESPONSE_MESSAGE, null);
        }
        for (JolokiaResponse entry : entries) {
            if (!entry.ok() && entry.errorType() != null && entry.errorType().contains(JolokiaErrors.MBEAN_ABSENT)) {
                brokerNames.forget(endpoint);
                break;
            }
        }
        return entries;
    }

    public JolokiaResponse readBrokerAttributes(Deadline deadline, String... attributes) {
        return onBroker(JolokiaRequest.read(brokerName(deadline), attributes), deadline, Optional.empty());
    }

    public JolokiaResponse execOnBroker(
            Deadline deadline, Optional<ResourceId> target, String operation, Object... arguments) {
        return onBroker(JolokiaRequest.exec(brokerName(deadline), operation, arguments), deadline, target);
    }

    /** A broker operation whose value is a JSON string; returns the parsed node. */
    public @Nullable JsonNode execOnBrokerParsed(Deadline deadline, String operation, Object... arguments) {
        JolokiaResponse response = execOnBroker(deadline, Optional.empty(), operation, arguments);
        if (!response.ok()) {
            throw JolokiaErrors.badResponse(node, "Operation " + operation + " failed: " + response.failure(), null);
        }
        return response.valueParsed(mapper);
    }

    private static Optional<UsernamePassword> account(Credentials credentials) {
        return switch (credentials) {
            case UsernamePassword account -> Optional.of(account);
            case Credentials.None none -> Optional.empty();
            case Credentials.BearerToken token ->
                throw Refusals.invalid(
                        "The ActiveMQ console accepts a username and password, or no credentials; it does not accept"
                                + " a bearer token.");
        };
    }

    private static int permits(int operations) {
        return Math.max(1, (operations + OPERATIONS_PER_PERMIT - 1) / OPERATIONS_PER_PERMIT);
    }

    private JolokiaResponse toResponse(JsonNode node) {
        return mapper.treeToValue(node, JolokiaResponse.class);
    }

    private @Nullable JsonNode post(
            Object payload, int cost, String operation, Deadline deadline, Optional<ResourceId> target, boolean batch) {
        if (deadline.expired(clock)) {
            throw Deadlines.exceeded(node, Dispatch.NOT_SENT);
        }
        byte[] body = mapper.writeValueAsBytes(payload);
        try (Permit permit = interceptor.admit(new CallInfo(node, origin, Plane.MANAGEMENT, operation, cost, target))) {
            try {
                JsonNode answer = exchange(body, deadline);
                refusedOrigin(answer);
                permit.complete(Outcome.succeeded(), serverTime(answer, batch));
                return answer;
            } catch (BrokerException e) {
                permit.complete(Outcome.failed(e), Optional.empty());
                throw e;
            }
        }
    }

    /** Jolokia answers a refused origin with HTTP 200 and a 403 in the body, as one object even for a batch. */
    private void refusedOrigin(@Nullable JsonNode answer) {
        if (answer != null && answer.isObject() && answer.path("status").asInt() == 403) {
            String error = answer.path("error").asString("");
            if (error.contains("Origin")) {
                throw JolokiaErrors.originRefused(node, origin, error);
            }
        }
    }

    /** The broker's clock from the first successful entry, in epoch seconds. */
    private static Optional<Instant> serverTime(@Nullable JsonNode answer, boolean batch) {
        JsonNode entry = null;
        if (answer != null && batch && answer.isArray()) {
            for (JsonNode e : answer) {
                if (e.path("status").asInt() == 200 && !e.has("error")) {
                    entry = e;
                    break;
                }
            }
        } else if (answer != null && answer.path("status").asInt() == 200 && !answer.has("error")) {
            entry = answer;
        }
        if (entry == null || !entry.hasNonNull("timestamp")) {
            return Optional.empty();
        }
        return Optional.of(Instant.ofEpochSecond(entry.get("timestamp").asLong()));
    }

    private @Nullable JsonNode exchange(byte[] body, Deadline deadline) {
        Duration timeout = deadline.remaining(clock);
        Duration readTimeout = timeouts.call();
        if (timeout.compareTo(readTimeout) > 0) {
            timeout = readTimeout;
        }
        if (timeout.isZero()) {
            throw Deadlines.exceeded(node, Dispatch.NOT_SENT);
        }
        HttpRequest.Builder request = HttpRequest.newBuilder(endpoint)
                .timeout(timeout)
                .header("Origin", origin)
                .header("Content-Type", "application/json")
                .header("Accept", "application/json")
                .POST(HttpRequest.BodyPublishers.ofByteArray(body));
        Optional<UsernamePassword> account = account(credentials.get());
        if (account.isPresent()) {
            String pair =
                    account.get().username() + ":" + account.get().password().reveal();
            request.header(
                    "Authorization",
                    "Basic " + Base64.getEncoder().encodeToString(pair.getBytes(StandardCharsets.UTF_8)));
        }
        HttpResponse<InputStream> response;
        try {
            response = http.send(request.build(), HttpResponse.BodyHandlers.ofInputStream());
        } catch (IOException e) {
            // The broker may have restarted or been replaced at this address; learn its name again.
            brokerNames.forget(endpoint);
            throw transportFailure(e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw Deadlines.cancelled(node, e);
        }
        return read(response);
    }

    private @Nullable JsonNode read(HttpResponse<InputStream> response) {
        int status = response.statusCode();
        byte[] bytes;
        try (InputStream in = response.body()) {
            bytes = in.readNBytes((int) Math.min(Integer.MAX_VALUE - 8L, maxResponseBytes + 1));
        } catch (IOException e) {
            brokerNames.forget(endpoint);
            throw JolokiaErrors.unreachable(
                    node,
                    "Could not reach the broker at " + JolokiaErrors.hostPort(endpoint) + ": " + describe(e),
                    Dispatch.IN_DOUBT,
                    false,
                    e);
        }
        if (bytes.length > maxResponseBytes) {
            throw JolokiaErrors.responseTooLarge(node, maxResponseBytes);
        }
        if (status >= 300 && status < 400) {
            throw JolokiaErrors.wrongPath(
                    node,
                    "The broker redirected the request instead of answering it. That is the console, not the"
                            + " Jolokia agent: the URL should end in /api/jolokia.");
        }
        if (status == 401) {
            throw JolokiaErrors.credentialsRejected(
                    node, status, JolokiaErrors.CREDENTIALS_MESSAGE + challenge(response));
        }
        if (status == 403) {
            throw JolokiaErrors.credentialsRejected(
                    node,
                    status,
                    "The console refused this account. On 6.x the console admits only the admins group to"
                            + " /api/jolokia, and its allowed hosts must include the client's network.");
        }
        if (status == 404) {
            throw JolokiaErrors.wrongPath(node, JolokiaErrors.WRONG_PATH_MESSAGE);
        }
        if (status < 200 || status >= 300) {
            throw JolokiaErrors.badResponse(node, "The broker responded " + status + ".", null);
        }
        String type = response.headers().firstValue("Content-Type").orElse("").toLowerCase();
        if (!type.isEmpty() && !type.contains("json") && !type.startsWith("text/plain")) {
            String hint = type.startsWith("text/html")
                    ? " It answered with an HTML page, which is the console rather than the Jolokia agent:"
                            + " check that the URL ends in /api/jolokia."
                    : " The response content type was " + type + ", not JSON.";
            throw JolokiaErrors.badResponse(node, JolokiaErrors.BAD_RESPONSE_MESSAGE + hint, null);
        }
        if (bytes.length == 0) {
            return null;
        }
        try {
            return mapper.readTree(bytes);
        } catch (JacksonException e) {
            throw JolokiaErrors.badResponse(node, JolokiaErrors.BAD_RESPONSE_MESSAGE, e);
        }
    }

    /** Says which way the transport failed, so a slow broker does not read the same as a missing one. */
    private BrokerException transportFailure(IOException e) {
        String at = JolokiaErrors.hostPort(endpoint);
        if (hasCause(e, SSLException.class)) {
            return JolokiaErrors.tls(node, JolokiaErrors.TLS_MESSAGE, e);
        }
        if (hasCause(e, HttpConnectTimeoutException.class)) {
            return JolokiaErrors.unreachable(
                    node,
                    "The broker at " + at + " did not accept the connection within the connect timeout.",
                    Dispatch.NOT_SENT,
                    true,
                    e);
        }
        if (hasCause(e, HttpTimeoutException.class)) {
            return JolokiaErrors.unreachable(
                    node,
                    "The broker at " + at + " accepted the connection but did not answer within the read timeout.",
                    Dispatch.IN_DOUBT,
                    false,
                    e);
        }
        if (hasCause(e, ConnectException.class)) {
            return JolokiaErrors.unreachable(
                    node, "Connection refused: nothing is listening at " + at + ".", Dispatch.NOT_SENT, true, e);
        }
        if (hasCause(e, UnknownHostException.class)) {
            return JolokiaErrors.unreachable(
                    node, "The host name of " + at + " does not resolve.", Dispatch.NOT_SENT, false, e);
        }
        return JolokiaErrors.unreachable(
                node, "Could not reach the broker at " + at + ": " + describe(e), Dispatch.IN_DOUBT, false, e);
    }

    private static String describe(Throwable e) {
        Throwable root = e;
        while (root.getCause() != null && root.getCause() != root) {
            root = root.getCause();
        }
        return root.getMessage() != null ? root.getMessage() : root.getClass().getSimpleName();
    }

    private static String challenge(HttpResponse<?> response) {
        return response.headers()
                .firstValue("WWW-Authenticate")
                .map(String::trim)
                .filter(v -> !v.isBlank())
                .map(v -> " The broker asked for: " + v + ".")
                .orElse("");
    }

    private static boolean hasCause(Throwable t, Class<? extends Throwable> type) {
        for (Throwable c = t; c != null; c = c.getCause()) {
            if (type.isInstance(c)) {
                return true;
            }
        }
        return false;
    }
}
