package io.github.sudoitir.openbroker.artemis;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.sudoitir.openbroker.BrokerDrivers;
import io.github.sudoitir.openbroker.CallScope;
import io.github.sudoitir.openbroker.ClusterConnection;
import io.github.sudoitir.openbroker.Deadline;
import io.github.sudoitir.openbroker.NodeId;
import io.github.sudoitir.openbroker.messaging.BrowseRequest;
import io.github.sudoitir.openbroker.messaging.BulkOutcome;
import io.github.sudoitir.openbroker.messaging.Count;
import io.github.sudoitir.openbroker.messaging.Message;
import io.github.sudoitir.openbroker.messaging.MessageAction;
import io.github.sudoitir.openbroker.messaging.MessageFilter;
import io.github.sudoitir.openbroker.messaging.Position;
import io.github.sudoitir.openbroker.messaging.Selection;
import io.github.sudoitir.openbroker.model.Attributes;
import io.github.sudoitir.openbroker.model.ResourceId;
import io.github.sudoitir.openbroker.model.Scope;
import io.github.sudoitir.openbroker.model.Shard;
import io.github.sudoitir.openbroker.operation.Operation;
import java.time.Clock;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Supplier;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

/** What a retry costs in a large dead-letter queue: each is done within the default time of a call. */
@Testcontainers
class ArtemisLargeRetryIT {

    @Container
    static final GenericContainer<?> BROKER = TestBroker.container();

    private static final Selection ALL = new Selection.All(Optional.empty());

    private static BrokerDrivers drivers;
    private static ClusterConnection connection;

    @BeforeAll
    static void connect() {
        drivers = BrokerDrivers.of(List.of(new ArtemisDriver()));
        connection = drivers.connect(TestBroker.request(BROKER, TestBroker.USER, TestBroker.PASSWORD));
    }

    @AfterAll
    static void close() {
        drivers.close();
    }

    @Test
    void oneMessageOfAHundredThousandIsRetriedInTime() throws Exception {
        ResourceId deadLetters = deadLettered("one", 100_000);

        for (int offset : List.of(0, 900, 50_000, 99_800)) {
            Message message = at(deadLetters, offset);
            BulkOutcome outcome = timed(
                    "one message at " + offset + " of 100,000",
                    () -> bulk(deadLetters, new Selection.ById(Set.of(message.ref()))));
            assertThat(outcome.done()).isEqualTo(1);
        }
    }

    @Test
    void twentyThousandMessagesAreRetriedInTime() throws Exception {
        ResourceId deadLetters = deadLettered("all", 20_000);

        assertThat(timed("20,000 at once", () -> bulk(deadLetters, ALL)).done()).isEqualTo(20_000);
    }

    /** By id the broker takes some milliseconds for each, and the outcome says of every message what became of it. */
    @Test
    void aRetryByIdThatRunsOutOfTimeAccountsForEveryMessage() throws Exception {
        ResourceId deadLetters = deadLettered("each", 20_000);
        Selection every =
                new Selection.ByFilter(new MessageFilter("artemis.selector", "AMQPriority = 4"), Optional.empty());

        BulkOutcome outcome = timed("20,000 by id", () -> bulk(deadLetters, every));

        assertThat(outcome.done() + outcome.unknown() + outcome.notDone().size())
                .isEqualTo(20_000);
        assertThat(outcome.done()).isPositive();
    }

    @Test
    void aShortQueueIsRetriedInTime() throws Exception {
        ResourceId deadLetters = deadLettered("few", 199);

        assertThat(timed("199 by id", () -> bulk(deadLetters, ALL)).done()).isEqualTo(199);
    }

    private static <T> T timed(String what, Supplier<T> call) {
        long start = System.nanoTime();
        try {
            return call.get();
        } finally {
            System.out.printf("RETRY COST %s: %d ms%n", what, (System.nanoTime() - start) / 1_000_000);
        }
    }

    private static BulkOutcome bulk(ResourceId queue, Selection selection) {
        return connection
                .messages()
                .bulk(queue, Scope.whole(), selection, new MessageAction.Retry())
                .orThrow();
    }

    private static Message at(ResourceId queue, int offset) {
        return patiently(() -> connection
                .messages()
                .browse(
                        queue,
                        Scope.whole(),
                        new BrowseRequest(
                                new Position.AtOffsets(Map.of(Shard.node(NodeId.of("primary")), (long) offset)),
                                100,
                                Optional.empty(),
                                1024))
                .messages()
                .getFirst());
    }

    /** The queue of messages that were sent to another one and dead-lettered from it. */
    private static ResourceId deadLettered(String name, int count) throws Exception {
        ResourceId origin = queue("tck.large." + name);
        ResourceId deadLetters = queue("tck.large." + name + ".dead");
        assertThat(connection
                        .unwrap(ArtemisManagement.class)
                        .orElseThrow()
                        .jolokia(NodeId.of("primary"))
                        .execOnBroker(
                                "addAddressSettings(java.lang.String,java.lang.String)",
                                origin.name(),
                                "{\"deadLetterAddress\":\"" + deadLetters.name()
                                        + "\",\"autoCreateDeadLetterResources\":false}")
                        .ok())
                .isTrue();
        assertThat(BROKER.execInContainer(
                                "/var/lib/artemis-instance/bin/artemis",
                                "producer",
                                "--protocol",
                                "core",
                                "--user",
                                TestBroker.USER,
                                "--password",
                                TestBroker.PASSWORD,
                                "--destination",
                                "queue://" + origin.name(),
                                "--message-count",
                                String.valueOf(count),
                                "--commit-interval",
                                "1000")
                        .getExitCode())
                .isZero();
        assertThat(patiently(() -> connection
                                .messages()
                                .bulk(origin, Scope.whole(), ALL, new MessageAction.DeadLetter())
                                .orThrow())
                        .done())
                .isEqualTo(count);
        // The broker answers before the journal is written, and adds the messages to the queue after that.
        long until = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        while (!held(deadLetters).equals(Count.exact(count)) && System.nanoTime() < until) {
            Thread.sleep(100);
        }
        assertThat(held(deadLetters)).isEqualTo(Count.exact(count));
        return deadLetters;
    }

    private static Count held(ResourceId queue) {
        return connection
                .messages()
                .count(queue, Scope.whole(), Optional.empty())
                .orThrow()
                .count();
    }

    private static ResourceId queue(String name) {
        ResourceId id = ResourceId.of(ArtemisKinds.QUEUE.value(), name);
        connection
                .operations()
                .execute(id, new Operation.Create(Attributes.builder().build()), Scope.whole())
                .orThrow();
        return id;
    }

    private static <T> T patiently(Supplier<T> call) {
        return ScopedValue.where(CallScope.DEADLINE, Deadline.after(Duration.ofMinutes(3), Clock.systemUTC()))
                .call(call::get);
    }
}
