package io.github.sudoitir.openbroker.activemq.internal.jolokia;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.Map;
import java.util.function.Function;

/** A local HTTP server that answers each request with the next queued response and keeps what it was sent. */
public final class FixtureServer implements AutoCloseable {

    public record Answer(int status, Map<String, String> headers, String body) {}

    public record Received(String method, Map<String, List<String>> headers, String body) {}

    private final HttpServer server;
    private final Deque<Answer> answers = new ArrayDeque<>();
    private final List<Received> received = new ArrayList<>();
    private volatile Function<Received, Answer> router = r -> null;

    public FixtureServer() {
        try {
            server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        server.createContext("/", this::answer);
        server.start();
    }

    public URI endpoint() {
        return URI.create("http://127.0.0.1:" + server.getAddress().getPort() + "/api/jolokia");
    }

    public FixtureServer json(String body) {
        return respond(200, Map.of("Content-Type", "application/json"), body);
    }

    /** Answers every request with what {@code router} returns, once the queued answers are used. */
    public FixtureServer route(Function<Received, Answer> router) {
        this.router = router;
        return this;
    }

    public FixtureServer respond(int status, Map<String, String> headers, String body) {
        synchronized (answers) {
            answers.add(new Answer(status, headers, body));
        }
        return this;
    }

    public List<Received> received() {
        synchronized (answers) {
            return List.copyOf(received);
        }
    }

    private void answer(HttpExchange exchange) throws IOException {
        try (exchange) {
            String body = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
            Answer answer;
            synchronized (answers) {
                Received in = new Received(exchange.getRequestMethod(), Map.copyOf(exchange.getRequestHeaders()), body);
                received.add(in);
                answer = answers.poll();
                if (answer == null) {
                    answer = router.apply(in);
                }
            }
            if (answer == null) {
                exchange.sendResponseHeaders(500, -1);
                return;
            }
            answer.headers()
                    .forEach((name, value) -> exchange.getResponseHeaders().add(name, value));
            byte[] out = answer.body().getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(answer.status(), out.length == 0 ? -1 : out.length);
            if (out.length > 0) {
                exchange.getResponseBody().write(out);
            }
        }
    }

    @Override
    public void close() {
        server.stop(0);
    }
}
