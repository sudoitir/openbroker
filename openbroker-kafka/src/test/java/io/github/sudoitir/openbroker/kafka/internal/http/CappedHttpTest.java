package io.github.sudoitir.openbroker.kafka.internal.http;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.sun.net.httpserver.HttpServer;
import io.github.sudoitir.openbroker.BrokerException;
import io.github.sudoitir.openbroker.Dispatch;
import io.github.sudoitir.openbroker.ErrorReasons;
import io.github.sudoitir.openbroker.Status;
import io.github.sudoitir.openbroker.kafka.internal.http.CappedHttp.Redactor;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.URI;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class CappedHttpTest {

    private static final CappedHttp.Target TARGET =
            new CappedHttp.Target("the Connect cluster", "application/json", "application/json");
    private static final Duration LIMIT = Duration.ofSeconds(5);

    private final CappedHttp http = new CappedHttp();
    private HttpServer server;
    private final AtomicInteger followed = new AtomicInteger();

    @BeforeEach
    void start() throws IOException {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/big", exchange -> {
            byte[] body = new byte[CappedHttp.CAP + 1];
            exchange.sendResponseHeaders(200, body.length);
            exchange.getResponseBody().write(body);
            exchange.close();
        });
        server.createContext("/moved", exchange -> {
            exchange.getResponseHeaders().add("Location", "/landed");
            exchange.sendResponseHeaders(302, -1);
            exchange.close();
        });
        server.createContext("/landed", exchange -> {
            followed.incrementAndGet();
            exchange.sendResponseHeaders(200, -1);
            exchange.close();
        });
        server.createContext("/ok", exchange -> {
            byte[] body = "hello".getBytes();
            exchange.sendResponseHeaders(200, body.length);
            exchange.getResponseBody().write(body);
            exchange.close();
        });
        server.start();
    }

    @AfterEach
    void stop() {
        server.stop(0);
        http.close();
    }

    private URI uri(String path) {
        return URI.create("http://127.0.0.1:" + server.getAddress().getPort() + path);
    }

    @Test
    void anAddressWhereNothingListensIsSaidInWords() {
        URI gone = uri("/ok");
        server.stop(0);
        assertThatThrownBy(() -> http.exchange(TARGET, "GET", gone, null, Redactor.none(), false, LIMIT))
                .isInstanceOf(BrokerException.class)
                .hasMessage("Could not reach the Connect cluster: nothing accepted a connection at its address.");
    }

    @Test
    void aPeerThatHangsUpIsReportedInTheClientsOwnWords() throws IOException {
        try (ServerSocket silent = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
            Thread.ofVirtual().start(() -> {
                // The client asks a second time when the first connection ends without an answer.
                while (!silent.isClosed()) {
                    try (Socket socket = silent.accept()) {
                        socket.getInputStream().read(new byte[1024]);
                    } catch (IOException _) {
                        // The client hung up, or the test closed the server.
                    }
                }
            });
            URI address = URI.create("http://127.0.0.1:" + silent.getLocalPort() + "/");
            assertThatThrownBy(() -> http.exchange(TARGET, "GET", address, null, Redactor.none(), false, LIMIT))
                    .isInstanceOf(BrokerException.class)
                    .hasMessageStartingWith("Could not reach the Connect cluster: ")
                    .hasMessageNotContaining("Exception");
        }
    }

    @Test
    void aHostThatDoesNotExistIsSaidInWords() {
        URI unknown = URI.create("http://no-such-host.invalid:8083/");
        assertThatThrownBy(() -> http.exchange(TARGET, "GET", unknown, null, Redactor.none(), false, LIMIT))
                .isInstanceOf(BrokerException.class)
                .hasMessage("Could not reach the Connect cluster: the host name was not found.");
    }

    @Test
    void aReplyIsReturnedWithItsStatusAndBody() {
        CappedHttp.Reply reply = http.exchange(TARGET, "GET", uri("/ok"), null, Redactor.none(), false, LIMIT);
        assertThat(reply.status()).isEqualTo(200);
        assertThat(new String(reply.body())).isEqualTo("hello");
        assertThat(reply.toString()).doesNotContain("104").contains("bytes=5");
    }

    @Test
    void aBodyPastTheCapIsAbortedAndNamesTheTarget() {
        assertThatThrownBy(() -> http.exchange(TARGET, "GET", uri("/big"), null, Redactor.none(), false, LIMIT))
                .isInstanceOfSatisfying(BrokerException.class, e -> {
                    assertThat(e.status()).isEqualTo(Status.RESOURCE_EXHAUSTED);
                    assertThat(e.info().reason()).isEqualTo(ErrorReasons.RESPONSE_TOO_LARGE);
                    assertThat(e.getMessage()).startsWith("The Connect cluster's response was larger than");
                });
    }

    @Test
    void aRedirectIsReturnedNotFollowed() {
        CappedHttp.Reply reply = http.exchange(TARGET, "GET", uri("/moved"), null, Redactor.none(), false, LIMIT);
        assertThat(reply.status()).isEqualTo(302);
        assertThat(followed).hasValue(0);
    }

    @Test
    void anUnreachableEndpointIsNamedByTheTargetAndDispatchSaysWhetherItWasSent() {
        server.stop(0);
        assertThatThrownBy(() -> http.exchange(TARGET, "GET", uri("/ok"), null, Redactor.none(), false, LIMIT))
                .isInstanceOfSatisfying(BrokerException.class, e -> {
                    assertThat(e.status()).isEqualTo(Status.UNAVAILABLE);
                    assertThat(e.getMessage()).startsWith("Could not reach the Connect cluster");
                    assertThat(e.dispatch()).isEqualTo(Dispatch.NOT_SENT);
                });
        assertThatThrownBy(() -> http.exchange(TARGET, "PUT", uri("/ok"), new byte[0], Redactor.none(), true, LIMIT))
                .isInstanceOfSatisfying(
                        BrokerException.class, e -> assertThat(e.dispatch()).isEqualTo(Dispatch.IN_DOUBT));
    }

    @Test
    void aFailureIsLoggedUnderTheTargetsNameAndRedacted() {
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
            CappedHttp.logFailure(TARGET, Redactor.of("ops", "p4ssw0rd-long"), "401 for ops:p4ssw0rd-long");
        } finally {
            logger.removeHandler(handler);
        }
        assertThat(lines).singleElement().satisfies(line -> {
            assertThat(line).startsWith("The Connect cluster call failed");
            assertThat(line).doesNotContain("p4ssw0rd-long");
        });
        assertThat(Level.WARNING).isNotNull();
    }

    @Test
    void theCredentialIsSentAsBasicAuthorization() {
        assertThat(Redactor.of("ops", "pw").authorization()).hasValue("Basic b3BzOnB3");
        assertThat(Redactor.none().authorization()).isEmpty();
    }

    @Test
    void aShortPasswordIsStrippedWhenItStandsAlone() {
        assertThat(Redactor.of("u", "ab").apply("failed ab now")).doesNotContain("ab");
        assertThat(Redactor.of("u", "ab").apply("about")).contains("about");
        assertThat(Redactor.of("u", "ab").leaks("failed ab now")).isTrue();
    }

    @Test
    void thePairAndItsEncodedFormAreStrippedAtAnyLength() {
        Redactor redactor = Redactor.of("ops", "pw");
        assertThat(redactor.apply("header Basic b3BzOnB3 and ops:pw"))
                .doesNotContain("b3BzOnB3")
                .doesNotContain("ops:pw");
        assertThat(redactor.apply(null)).isEmpty();
    }
}
