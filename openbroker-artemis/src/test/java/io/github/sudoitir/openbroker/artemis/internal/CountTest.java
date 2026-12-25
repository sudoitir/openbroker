package io.github.sudoitir.openbroker.artemis.internal;

import static org.assertj.core.api.Assertions.assertThat;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import io.github.sudoitir.openbroker.BrokerDrivers;
import io.github.sudoitir.openbroker.BrokerException;
import io.github.sudoitir.openbroker.CallScope;
import io.github.sudoitir.openbroker.ClusterConnection;
import io.github.sudoitir.openbroker.ClusterSpec;
import io.github.sudoitir.openbroker.ConnectOptions;
import io.github.sudoitir.openbroker.ConnectRequest;
import io.github.sudoitir.openbroker.CredentialSource;
import io.github.sudoitir.openbroker.Credentials;
import io.github.sudoitir.openbroker.Deadline;
import io.github.sudoitir.openbroker.Endpoint;
import io.github.sudoitir.openbroker.NodeId;
import io.github.sudoitir.openbroker.NodeSpec;
import io.github.sudoitir.openbroker.Partial;
import io.github.sudoitir.openbroker.Plane;
import io.github.sudoitir.openbroker.Status;
import io.github.sudoitir.openbroker.Timeouts;
import io.github.sudoitir.openbroker.artemis.ArtemisKinds;
import io.github.sudoitir.openbroker.messaging.Count;
import io.github.sudoitir.openbroker.messaging.MessageField;
import io.github.sudoitir.openbroker.messaging.MessageFilter;
import io.github.sudoitir.openbroker.model.ResourceId;
import io.github.sudoitir.openbroker.model.Scope;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.LongStream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/** Counts on a broker that looks at the first 200 messages only, played by a server that answers by what it is asked. */
class CountTest {

    private static final Pattern PAGE = Pattern.compile("\"arguments\":\\[(\\d+),(\\d+)");
    private static final int MESSAGES = 1_000;

    /** How many messages match, and how many of those are among the first 200. */
    private volatile long matching;

    private volatile long counted;
    private volatile String groups = "{}";
    private volatile Duration pause = Duration.ZERO;
    private volatile int slowFrom;
    private volatile int looks;
    private volatile int counts;
    private volatile long countedAgain = -1;
    private volatile boolean settingsAllowed = true;

    private HttpServer server;
    private BrokerDrivers drivers;
    private ClusterConnection cluster;

    @BeforeEach
    void start() throws IOException {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", this::answer);
        server.start();
        drivers = BrokerDrivers.load();
        cluster = connect(ConnectOptions.defaults());
    }

    private ClusterConnection connect(ConnectOptions options) {
        return drivers.connect(new ConnectRequest(
                "artemis",
                ClusterSpec.ofNodes(List.of(new NodeSpec(
                        NodeId.of("n1"),
                        List.of(Endpoint.of(
                                Plane.MANAGEMENT,
                                "jolokia",
                                "http://127.0.0.1:" + server.getAddress().getPort() + "/console/jolokia"))))),
                CredentialSource.of(Credentials.usernamePassword("artemis", "artemis")),
                options));
    }

    @AfterEach
    void stop() {
        cluster.close();
        drivers.close();
        server.stop(0);
    }

    @ParameterizedTest
    @CsvSource({"0,0", "1,0", "2,0", "6,1", "60,60", "60,0", "999,199", "1000,200"})
    void whatMatchesIsCountedInTheWholeQueue(long all, long first) {
        matching = all;
        counted = first;

        assertThat(count()).isEqualTo(Count.exact(all));
        assertThat(looks).isLessThanOrEqualTo(12);
    }

    @Test
    void aSearchThatTakesTooLongSaysWhatItKnows() {
        matching = 700;
        pause = Duration.ofMillis(200);

        Count count = ScopedValue.where(CallScope.DEADLINE, Deadline.after(Duration.ofSeconds(2), Clock.systemUTC()))
                .call(this::count);

        assertThat(count)
                .isInstanceOfSatisfying(
                        Count.Unavailable.class,
                        unavailable -> assertThat(unavailable.reason()).startsWith("At least "));
    }

    @Test
    void aLookThatOutlastsTheCallSaysWhatItKnows() {
        matching = 700;
        slowFrom = 4;
        pause = Duration.ofSeconds(5);

        Count count = ScopedValue.where(CallScope.DEADLINE, Deadline.after(Duration.ofSeconds(2), Clock.systemUTC()))
                .call(this::count);

        assertThat(count)
                .isInstanceOfSatisfying(
                        Count.Unavailable.class,
                        unavailable -> assertThat(unavailable.reason()).startsWith("At least 501 "));
    }

    /** The connection waits less for one answer than the caller does for all. */
    @Test
    void aLookThatOutlastsTheConnectionsTimeoutSaysWhatItKnows() {
        cluster.close();
        cluster = connect(
                ConnectOptions.defaults().withTimeouts(Timeouts.fixed(Duration.ofSeconds(3), Duration.ofMillis(500))));
        matching = 700;
        slowFrom = 4;
        pause = Duration.ofSeconds(2);

        Count count = ScopedValue.where(CallScope.DEADLINE, Deadline.after(Duration.ofSeconds(20), Clock.systemUTC()))
                .call(this::count);

        assertThat(count)
                .isInstanceOfSatisfying(
                        Count.Unavailable.class,
                        unavailable -> assertThat(unavailable.reason()).startsWith("At least 501 "));
    }

    /** From 2.50 on the broker counts all, and one more message can arrive before the driver looks for it. */
    @Test
    void aMessageThatArrivesInBetweenIsNotSearchedFor() {
        matching = 701;
        counted = 700;
        countedAgain = 701;

        assertThat(count()).isEqualTo(Count.exact(701));
        assertThat(looks).isEqualTo(1);
    }

    /** Without the page size a count above 200 proves nothing. */
    @Test
    void aCountWithoutTheRightToReadTheSettingsIsSearchedFor() {
        matching = 900;
        counted = 300;
        settingsAllowed = false;

        assertThat(count()).isEqualTo(Count.exact(900));
    }

    @ParameterizedTest
    @CsvSource({"200,true", "1000,false"})
    void groupsAreCheckedWithoutTheRightToReadTheSettings(long all, boolean given) {
        groups = "{\"a\":150,\"b\":50}";
        matching = all;
        settingsAllowed = false;

        Partial<Map<String, Long>> found =
                cluster.messages().countBy(queue(), Scope.whole(), MessageField.property("colour"));

        assertThat(found.isComplete()).isEqualTo(given);
        if (!given) {
            assertThat(found.failures().values())
                    .extracting(BrokerException::status)
                    .containsExactly(Status.UNIMPLEMENTED);
        }
    }

    @ParameterizedTest
    @CsvSource(
            delimiter = '|',
            value = {
                "{\"a\":150,\"b\":50} | 1000 | false",
                "{\"a\":150,\"b\":50} | 200 | true",
                "{\"a\":150,\"b\":51} | 1000 | true"
            })
    void groupsOfTheFirstMessagesOnlyAreNotGiven(String answer, long all, boolean given) {
        groups = answer;
        matching = all;

        Partial<Map<String, Long>> found =
                cluster.messages().countBy(queue(), Scope.whole(), MessageField.property("colour"));

        assertThat(found.isComplete()).isEqualTo(given);
        assertThat(found.value().isEmpty()).isEqualTo(!given);
    }

    private Count count() {
        return cluster.messages()
                .count(queue(), Scope.whole(), Optional.of(new MessageFilter("artemis.selector", "n = 1")))
                .orThrow()
                .count();
    }

    private static ResourceId queue() {
        return ResourceId.of(ArtemisKinds.QUEUE.value(), "q");
    }

    private void answer(HttpExchange exchange) throws IOException {
        try (exchange) {
            String body = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
            byte[] out = value(body).getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().add("Content-Type", "application/json");
            exchange.sendResponseHeaders(200, out.length);
            exchange.getResponseBody().write(out);
        }
    }

    private String value(String request) {
        String value;
        if (request.contains("browse(")) {
            value = page(request);
        } else if (request.contains("countMessages(java.lang.String,")) {
            value = groups;
        } else if (request.contains("countMessages(")) {
            value = String.valueOf(++counts > 1 && countedAgain >= 0 ? countedAgain : counted);
        } else if (request.contains("AddressSettings") && !settingsAllowed) {
            return "{\"status\":403,\"error_type\":\"java.lang.SecurityException\",\"error\":\"not allowed\"}";
        } else if (request.contains("AddressSettings")) {
            value = "\"{}\"";
        } else if (request.contains("MessageCount")) {
            value = "{\"MessageCount\":" + MESSAGES + "}";
        } else if (request.contains("subcomponent=queues")) {
            value = "[\"org.apache.activemq.artemis:address=\\\"q\\\",broker=\\\"primary\\\",component=addresses,"
                    + "queue=\\\"q\\\",routing-type=\\\"anycast\\\",subcomponent=queues\"]";
        } else {
            return FixtureServer.fixture("search-broker.json");
        }
        return "{\"status\":200,\"value\":" + value + "}";
    }

    private String page(String request) {
        looks++;
        try {
            Thread.sleep(looks < slowFrom ? Duration.ZERO : pause);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        Matcher arguments = PAGE.matcher(request);
        assertThat(arguments.find()).as(request).isTrue();
        long size = Long.parseLong(arguments.group(2));
        long from = (Long.parseLong(arguments.group(1)) - 1) * size;
        return LongStream.range(from, Math.max(from, Math.min(matching, from + size)))
                .mapToObj(id -> "{\"messageID\":" + id + "}")
                .collect(Collectors.joining(",", "[", "]"));
    }
}
