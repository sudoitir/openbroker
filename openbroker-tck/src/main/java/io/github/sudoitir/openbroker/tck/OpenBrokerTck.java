package io.github.sudoitir.openbroker.tck;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assumptions.assumeFalse;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import io.github.sudoitir.openbroker.BrokerDrivers;
import io.github.sudoitir.openbroker.BrokerException;
import io.github.sudoitir.openbroker.CallInterceptor;
import io.github.sudoitir.openbroker.CallScope;
import io.github.sudoitir.openbroker.ClusterConnection;
import io.github.sudoitir.openbroker.ConnectRequest;
import io.github.sudoitir.openbroker.Deadline;
import io.github.sudoitir.openbroker.Dispatch;
import io.github.sudoitir.openbroker.ErrorReasons;
import io.github.sudoitir.openbroker.NodeOutcome;
import io.github.sudoitir.openbroker.Outcome;
import io.github.sudoitir.openbroker.Partial;
import io.github.sudoitir.openbroker.Permit;
import io.github.sudoitir.openbroker.Status;
import io.github.sudoitir.openbroker.access.AccessSnapshot;
import io.github.sudoitir.openbroker.access.Assessment;
import io.github.sudoitir.openbroker.access.Capability;
import io.github.sudoitir.openbroker.messaging.BrowsePage;
import io.github.sudoitir.openbroker.messaging.BrowseRequest;
import io.github.sudoitir.openbroker.messaging.BulkEnd;
import io.github.sudoitir.openbroker.messaging.BulkOutcome;
import io.github.sudoitir.openbroker.messaging.BulkPreview;
import io.github.sudoitir.openbroker.messaging.Count;
import io.github.sudoitir.openbroker.messaging.Disposition;
import io.github.sudoitir.openbroker.messaging.Guarantee;
import io.github.sudoitir.openbroker.messaging.Message;
import io.github.sudoitir.openbroker.messaging.MessageAction;
import io.github.sudoitir.openbroker.messaging.MessageBody;
import io.github.sudoitir.openbroker.messaging.MessageFilter;
import io.github.sudoitir.openbroker.messaging.MessageHeaders;
import io.github.sudoitir.openbroker.messaging.OutboundMessage;
import io.github.sudoitir.openbroker.messaging.PeekEffect;
import io.github.sudoitir.openbroker.messaging.PeekRequest;
import io.github.sudoitir.openbroker.messaging.PeekResult;
import io.github.sudoitir.openbroker.messaging.Position;
import io.github.sudoitir.openbroker.messaging.PropertyValue;
import io.github.sudoitir.openbroker.messaging.Receiver;
import io.github.sudoitir.openbroker.messaging.ReceiverOptions;
import io.github.sudoitir.openbroker.messaging.Selection;
import io.github.sudoitir.openbroker.messaging.SendTarget;
import io.github.sudoitir.openbroker.messaging.Sender;
import io.github.sudoitir.openbroker.messaging.SenderOptions;
import io.github.sudoitir.openbroker.messaging.Total;
import io.github.sudoitir.openbroker.messaging.Transport;
import io.github.sudoitir.openbroker.model.AttributeKey;
import io.github.sudoitir.openbroker.model.Delivery;
import io.github.sudoitir.openbroker.model.Kind;
import io.github.sudoitir.openbroker.model.MetricKeys;
import io.github.sudoitir.openbroker.model.MetricValue;
import io.github.sudoitir.openbroker.model.NodeDescription;
import io.github.sudoitir.openbroker.model.Ordering;
import io.github.sudoitir.openbroker.model.ResourceClass;
import io.github.sudoitir.openbroker.model.ResourceId;
import io.github.sudoitir.openbroker.model.ResourcePage;
import io.github.sudoitir.openbroker.model.ResourceQuery;
import io.github.sudoitir.openbroker.model.Scope;
import io.github.sudoitir.openbroker.model.Serving;
import io.github.sudoitir.openbroker.model.Shard;
import io.github.sudoitir.openbroker.model.StandardAttributes;
import io.github.sudoitir.openbroker.model.Verb;
import io.github.sudoitir.openbroker.notification.BrokerEvent;
import io.github.sudoitir.openbroker.notification.EventTypes;
import io.github.sudoitir.openbroker.notification.Gap;
import io.github.sudoitir.openbroker.notification.NotificationListener;
import io.github.sudoitir.openbroker.notification.StreamState;
import io.github.sudoitir.openbroker.operation.EtagBasis;
import io.github.sudoitir.openbroker.operation.Operation;
import io.github.sudoitir.openbroker.operation.OperationResult;
import io.github.sudoitir.openbroker.operation.Precondition;
import io.github.sudoitir.openbroker.operation.Preview;
import java.io.IOException;
import java.io.InputStream;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.io.UncheckedIOException;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Random;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import java.util.logging.SimpleFormatter;
import java.util.stream.Collectors;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * The conformance kit. Extend it in a driver's integration test and return a {@link TckEnvironment}
 * backed by a real broker; every case checks one promise of the SDK, and a case whose verb or
 * capability the driver does not declare is skipped, not failed.
 */
public abstract class OpenBrokerTck {

    private BrokerDrivers drivers;
    private ClusterConnection connection;
    private TckEnvironment env;

    /** The environment; called once per test. */
    protected abstract TckEnvironment environment();

    @BeforeEach
    void connect() {
        env = environment();
        drivers = BrokerDrivers.of(List.of(env.driver()));
        connection = drivers.connect(env.request());
    }

    @AfterEach
    void disconnect() {
        connection.close();
        drivers.close();
    }

    // Connection and nodes.

    @Test
    void describesEveryNodeOfTheCluster() {
        Partial<List<NodeDescription>> nodes = connection.nodes().describe(Scope.whole());
        assertThat(nodes.failures()).isEmpty();
        assertThat(nodes.value()).hasSize(env.request().cluster().nodes().size());
        assertThat(nodes.value()).allSatisfy(n -> assertThat(n.nativeId()).isNotBlank());
    }

    /** Every node measure the SDK defines, which no node may report as a negative number. */
    private static final List<AttributeKey<MetricValue>> NODE_MEASURES = List.of(
            MetricKeys.NODE_MEMORY_USED,
            MetricKeys.NODE_MEMORY_LIMIT,
            MetricKeys.NODE_STORE_USED,
            MetricKeys.NODE_STORE_LIMIT,
            MetricKeys.NODE_DISK_FREE,
            MetricKeys.NODE_DISK_FREE_LIMIT,
            MetricKeys.NODE_DISK_USAGE,
            MetricKeys.NODE_DISK_USAGE_LIMIT,
            MetricKeys.NODE_FILE_DESCRIPTORS_USED,
            MetricKeys.NODE_FILE_DESCRIPTORS_LIMIT,
            MetricKeys.NODE_CONNECTION_COUNT,
            MetricKeys.NODE_UPTIME);

    @Test
    void aNodeReportsItsLoadOrLeavesItOutAndNeverReportsANegative() {
        var nodes = connection.nodes().describe(Scope.whole());
        assertThat(nodes.failures()).isEmpty();
        assertThat(nodes.value()).allSatisfy(node -> {
            for (AttributeKey<MetricValue> key : NODE_MEASURES) {
                node.attributes()
                        .get(key)
                        .ifPresent(v -> assertThat(v.value())
                                .as("%s of %s", key.name(), node.nativeId())
                                .isGreaterThanOrEqualTo(0));
            }
            // A fraction of the disk is between none and all of it.
            for (AttributeKey<MetricValue> fraction :
                    List.of(MetricKeys.NODE_DISK_USAGE, MetricKeys.NODE_DISK_USAGE_LIMIT)) {
                node.attributes()
                        .get(fraction)
                        .ifPresent(v -> assertThat(v.value())
                                .as("%s of %s", fraction.name(), node.nativeId())
                                .isLessThanOrEqualTo(1));
            }
        });
    }

    @Test
    void everyServingNodeReportsTheLoadTheDriverDeclares() throws InterruptedException {
        Set<AttributeKey<MetricValue>> declared = env.nodeMeasures();
        assumeTrue(!declared.isEmpty(), "this driver declares no node load measures");
        // A system that samples node statistics on a timer reports no load for a node until its first sample,
        // so a cluster that has just started is given time to report before the case judges it.
        long giveUpAt = System.nanoTime() + Duration.ofSeconds(40).toNanos();
        List<NodeDescription> serving;
        while (true) {
            var nodes = connection.nodes().describe(Scope.whole());
            assertThat(nodes.failures()).isEmpty();
            serving = nodes.value().stream()
                    .filter(node -> node.membership().serving() == Serving.ACTIVE)
                    .toList();
            if (reportsAll(serving, declared) || System.nanoTime() > giveUpAt) {
                break;
            }
            Thread.sleep(1000);
        }
        assertThat(serving).isNotEmpty().allSatisfy(node -> {
            for (AttributeKey<MetricValue> key : declared) {
                assertThat(node.attributes().get(key))
                        .as("%s of %s", key.name(), node.nativeId())
                        .isPresent();
            }
        });
    }

    private static boolean reportsAll(List<NodeDescription> nodes, Set<AttributeKey<MetricValue>> declared) {
        return !nodes.isEmpty()
                && nodes.stream()
                        .allMatch(node -> declared.stream()
                                .allMatch(key -> node.attributes().get(key).isPresent()));
    }

    @Test
    void verifiesWithoutKeepingAConnection() {
        var report = drivers.verify(env.request());
        assertThat(report.nodes().failures()).isEmpty();
        assertThat(report.access().of(Capability.MANAGEMENT_READ).status()).isEqualTo(Assessment.Status.AVAILABLE);
    }

    @Test
    void verifyNamesEveryNodesOutcome() {
        var report = drivers.verify(env.request());
        var nodes = report.nodes();
        assertThat(nodes.value()).isNotEmpty();
        assertThat(nodes.failures()).isEmpty();
        assertThat(nodes.outcomes().keySet())
                .containsExactlyInAnyOrderElementsOf(
                        nodes.value().stream().map(NodeDescription::node).toList());
        assertThat(nodes.outcomes().values())
                .allSatisfy(o -> assertThat(o).isIn(NodeOutcome.APPLIED, NodeOutcome.SKIPPED));
    }

    @Test
    void verifyClassifiesAnUnreachableAddress() throws IOException {
        int closed;
        try (ServerSocket probe = new ServerSocket(0)) {
            closed = probe.getLocalPort();
        }
        for (String[] address :
                new String[][] {{"tck-no-such-host.invalid", "9"}, {"127.0.0.1", String.valueOf(closed)}}) {
            ConnectRequest request = env.requestToAddress(address[0], Integer.parseInt(address[1]))
                    .orElse(null);
            assumeTrue(request != null, "The driver gives no request to an address");
            long started = System.nanoTime();
            // Verify either fails as a whole, or names each node's failure: nothing answered either way.
            BrokerException failure;
            try {
                failure = drivers.verify(request).nodes().failures().values().stream()
                        .findFirst()
                        .orElse(null);
                assertThat(failure)
                        .as("an unreachable address is reported, not verified")
                        .isNotNull();
            } catch (BrokerException e) {
                failure = e;
            }
            assertThat(failure.status()).as(address[0] + ":" + address[1]).isEqualTo(Status.UNAVAILABLE);
            assertThat(failure.reason()).isEqualTo(ErrorReasons.UNREACHABLE);
            assertThat(failure.dispatch()).isEqualTo(Dispatch.NOT_SENT);
            assertThat(TimeUnit.NANOSECONDS.toSeconds(System.nanoTime() - started))
                    .as("an unreachable address fails fast")
                    .isLessThan(8);
        }
    }

    @Test
    void aWrongPasswordFailsAsUnauthenticatedWithoutShowingIt() {
        String wrong = "tck-wrong-" + UUID.randomUUID();
        try (ClusterConnection bad = drivers.connect(env.requestWithWrongPassword(wrong))) {
            Partial<List<NodeDescription>> nodes = bad.nodes().describe(Scope.whole());
            assertThat(nodes.failures()).isNotEmpty();
            assertThat(nodes.failures().values()).allSatisfy(e -> {
                assertThat(e.status()).isIn(Status.UNAUTHENTICATED, Status.PERMISSION_DENIED);
                assertThat(e.reason()).isEqualTo(ErrorReasons.CREDENTIALS_REJECTED);
                assertThat(e.toString()).doesNotContain(wrong);
                assertThat(String.valueOf(e.getMessage())).doesNotContain(wrong);
                assertThat(e.info().metadata().values()).noneMatch(v -> v.contains(wrong));
            });
        } catch (BrokerException e) {
            assertThat(e.reason()).isEqualTo(ErrorReasons.CREDENTIALS_REJECTED);
            assertThat(e.toString()).doesNotContain(wrong);
        }
    }

    /** What reaches {@code java.util.logging}, at any level, while the management plane refuses a sign-in. */
    @Test
    void aWrongPasswordNeverReachesTheLogs() {
        String wrong = "tck-wrong-" + UUID.randomUUID();
        StringBuffer logged = new StringBuffer();
        Handler recorder = new Handler() {
            @Override
            public void publish(LogRecord entry) {
                logged.append(new SimpleFormatter().format(entry));
            }

            @Override
            public void flush() {}

            @Override
            public void close() {}
        };
        recorder.setLevel(Level.ALL);
        Logger logger = Logger.getLogger("");
        Level before = logger.getLevel();
        logger.setLevel(Level.ALL);
        logger.addHandler(recorder);
        try {
            System.getLogger("io.github.sudoitir.openbroker.tck").log(System.Logger.Level.TRACE, "recording");
            assumeTrue(
                    logged.toString().contains("recording"), "System.Logger does not write to java.util.logging here");
            try (ClusterConnection bad = drivers.connect(env.requestWithWrongPassword(wrong))) {
                bad.nodes().describe(Scope.whole());
            } catch (BrokerException e) {
                StringWriter trace = new StringWriter();
                e.printStackTrace(new PrintWriter(trace));
                assertThat(trace.toString()).doesNotContain(wrong);
            }
        } finally {
            logger.removeHandler(recorder);
            logger.setLevel(before);
        }
        assertThat(logged.toString()).doesNotContain(wrong);
    }

    @Test
    void anExpiredDeadlineFailsAsDeadlineExceeded() throws Exception {
        Deadline past = new Deadline(Instant.now().minusSeconds(1));
        assertThatThrownBy(() -> ScopedValue.where(CallScope.DEADLINE, past)
                        .call(() -> connection
                                .resources()
                                .read(ResourceQuery.of(ResourceClass.SUBSCRIPTION))
                                .orThrow()))
                .isInstanceOfSatisfying(
                        BrokerException.class, e -> assertThat(e.status()).isEqualTo(Status.DEADLINE_EXCEEDED));
    }

    @Test
    void theInterceptorAdmitsAndCompletesEveryCall() {
        AtomicInteger admitted = new AtomicInteger();
        AtomicInteger completed = new AtomicInteger();
        CallInterceptor counting = call -> {
            admitted.incrementAndGet();
            assertThat(call.cost()).isPositive();
            assertThat(call.operation()).isNotBlank();
            return new Permit() {
                @Override
                public void complete(Outcome outcome, Optional<Instant> serverTime) {
                    completed.incrementAndGet();
                }
            };
        };
        ConnectRequest r = env.request();
        try (ClusterConnection c = drivers.connect(new ConnectRequest(
                r.system(), r.cluster(), r.credentials(), r.options().withInterceptor(counting)))) {
            c.resources().read(ResourceQuery.of(ResourceClass.SUBSCRIPTION)).orThrow();
        }
        assertThat(admitted.get()).isPositive();
        assertThat(completed.get()).isEqualTo(admitted.get());
    }

    // Resources and kinds.

    @Test
    void everyKindDeclaresItsClassAndVerbs() {
        List<Kind> kinds = connection.resources().kinds();
        assertThat(kinds).isNotEmpty();
        assertThat(kinds).allSatisfy(k -> {
            assertThat(k.id().system()).isEqualTo(env.driver().system().id());
            assertThat(k.resourceClass()).isNotNull();
        });
        assertThat(kinds).anySatisfy(k -> assertThat(k.id()).isEqualTo(env.subscriptionKind()));
    }

    @Test
    void everyKindHasALabel() {
        assertThat(connection.resources().kinds()).allSatisfy(k -> {
            assertThat(k.label().singular()).isNotBlank();
            assertThat(k.label().plural()).isNotBlank();
        });
    }

    @Test
    void aCreatedSubscriptionIsListedWithItsClass() {
        ResourceId id = createSubscription();
        try {
            ResourcePage page = connection
                    .resources()
                    .read(ResourceQuery.of(env.subscriptionKind()).named(id.name()))
                    .orThrow();
            assertThat(page.items()).extracting(r -> r.id()).contains(id);
            assertThat(kind(env.subscriptionKind().value()).resourceClass()).isEqualTo(ResourceClass.SUBSCRIPTION);
        } finally {
            delete(id);
        }
    }

    @Test
    void listedDestinationReportsDeliveryModes() {
        ResourceId id = createSubscription();
        try {
            ResourcePage page = connection
                    .resources()
                    .read(ResourceQuery.of(ResourceClass.DESTINATION).named(id.name()))
                    .orThrow();
            assumeTrue(!page.items().isEmpty(), "The driver lists no destination for a created subscription");
            assertThat(page.items())
                    .allSatisfy(destination -> assertThat(
                                    destination.attributes().get(StandardAttributes.DELIVERY))
                            .as("the delivery modes of %s", destination.id())
                            .hasValueSatisfying(modes -> assertThat(modes.includes(Delivery.POINT_TO_POINT))
                                    .isTrue()));
        } finally {
            delete(id);
        }
    }

    @Test
    void anOrderingTheKindDoesNotDeclareIsRefused() {
        Kind k = kind(env.subscriptionKind().value());
        String undeclared = "tck-undeclared-field";
        assumeTrue(!k.orderings().contains(undeclared));
        assertThatThrownBy(() -> connection
                        .resources()
                        .read(ResourceQuery.of(k.id()).orderBy(List.of(Ordering.asc(undeclared))))
                        .orThrow())
                .isInstanceOfSatisfying(
                        BrokerException.class, e -> assertThat(e.status()).isEqualTo(Status.INVALID_ARGUMENT));
    }

    // Operations.

    @Test
    void createIsIdempotent() {
        assumeVerb(Verb.CREATE);
        ResourceId id = createSubscription();
        try {
            Partial<OperationResult> again = connection
                    .operations()
                    .execute(id, new Operation.Create(env.subscriptionAttributes(id.name())), Scope.whole());
            assertThat(again.failures()).isEmpty();
        } finally {
            delete(id);
        }
    }

    @Test
    void aPurgeLeavesNoMessageBehind() {
        assumeVerb(Verb.PURGE);
        ResourceId id = createSubscription();
        try {
            send(id, 5, "k", "v");
            connection
                    .operations()
                    .execute(id, Operation.purge(), Scope.whole())
                    .orThrow();
            assertThat(exactCount(id)).isZero();
        } finally {
            delete(id);
        }
    }

    @Test
    void anEtagRefusesARecreatedResourceButNotAGrownBacklog() {
        assumeVerb(Verb.PURGE);
        ResourceId id = createSubscription();
        try {
            send(id, 2, "k", "v");
            Preview preview = connection.operations().preview(id, Operation.purge(), Scope.whole());
            assertThat(preview.etag()).isNotBlank();

            send(id, 3, "k", "v");
            Partial<OperationResult> grown = connection
                    .operations()
                    .execute(id, Operation.purge(), Scope.whole(), Precondition.ifMatch(preview.etag()));
            assertThat(grown.failures()).isEmpty();

            Preview second = connection.operations().preview(id, Operation.purge(), Scope.whole());
            assumeTrue(
                    second.basis() == EtagBasis.INCARNATION,
                    "The etag holds no system-assigned identity (" + second.basis()
                            + "), so a recreated resource is not told apart");
            delete(id);
            createSubscription(id);
            Partial<OperationResult> recreated = connection
                    .operations()
                    .execute(id, Operation.purge(), Scope.whole(), Precondition.ifMatch(second.etag()));
            assertThat(recreated.failures().values())
                    .isNotEmpty()
                    .allSatisfy(e -> assertThat(e.status()).isEqualTo(Status.FAILED_PRECONDITION));
            assertThat(recreated.outcomes().values()).doesNotContain(NodeOutcome.APPLIED);
        } finally {
            delete(id);
        }
    }

    // Messages.

    @Test
    void aSentMessageIsBrowsedWithItsHeadersAndTypedProperties() {
        assumeVerb(Verb.BROWSE);
        ResourceId id = createSubscription();
        try {
            OutboundMessage out = new OutboundMessage(
                    MessageHeaders.builder()
                            .correlationId("tck-corr")
                            .type("tck.type")
                            .build(),
                    Map.of(
                            "text",
                            PropertyValue.of("hello"),
                            "number",
                            PropertyValue.of(42L),
                            "flag",
                            PropertyValue.of(true)),
                    MessageBody.of("tck-body".getBytes(StandardCharsets.UTF_8)),
                    Map.of());
            connection.messages().send(SendTarget.subscription(id), out);
            BrowsePage page = connection
                    .messages()
                    .browse(id, Scope.whole(), new BrowseRequest(Position.earliest(), 10, Optional.empty(), 1024));
            assertThat(page.messages()).hasSize(1);
            Message m = page.messages().getFirst();
            assertThat(m.headers().correlationId()).contains("tck-corr");
            assertThat(m.properties()).containsEntry("text", PropertyValue.of("hello"));
            assertThat(m.properties()).containsEntry("number", PropertyValue.of(42L));
            assertThat(m.properties()).containsEntry("flag", PropertyValue.of(true));
            assertThat(m.body().bytes())
                    .hasValueSatisfying(b -> assertThat(b.asUtf8()).isEqualTo("tck-body"));
        } finally {
            delete(id);
        }
    }

    @Test
    void aCopyLeavesTheSourceAndReproducesTheMessage() {
        assumeVerb(Verb.COPY_MESSAGES);
        assumeTrue(env.copiesMessages(), "The system of this run cannot copy a message");
        ResourceId source = createSubscription();
        ResourceId target = createSubscription();
        try {
            OutboundMessage out = new OutboundMessage(
                    MessageHeaders.empty(),
                    Map.of("text", PropertyValue.of("hello"), "number", PropertyValue.of(42L)),
                    MessageBody.of(new byte[] {0, (byte) 0xFF, 1, 2}),
                    Map.of());
            connection.messages().send(SendTarget.subscription(source), out);
            BrowseRequest all = new BrowseRequest(Position.earliest(), 10, Optional.empty(), 1024);
            Message original = connection
                    .messages()
                    .browse(source, Scope.whole(), all)
                    .messages()
                    .getFirst();

            BulkOutcome copied = connection
                    .messages()
                    .bulk(
                            source,
                            Scope.whole(),
                            new Selection.ById(Set.of(original.ref())),
                            new MessageAction.Copy(target))
                    .orThrow();

            assertThat(copied.done()).isEqualTo(1);
            assertThat(copied.notDone()).isEmpty();
            assertThat(connection.messages().browse(source, Scope.whole(), all).messages())
                    .hasSize(1);
            BrowsePage landed = connection.messages().browse(target, Scope.whole(), all);
            assertThat(landed.messages()).hasSize(1);
            Message copy = landed.messages().getFirst();
            assertThat(copy.body().bytes()).isEqualTo(original.body().bytes());
            assertThat(copy.headers().key()).isEqualTo(original.headers().key());
            assertThat(copy.properties()).containsAllEntriesOf(original.properties());
        } finally {
            delete(source);
            delete(target);
        }
    }

    @Test
    void aBrowseFromAnOffsetSkipsWhatComesBefore() {
        assumeVerb(Verb.BROWSE);
        ResourceId id = createSubscription();
        try {
            for (int i = 0; i < 4; i++) {
                send(id, 1, "n", String.valueOf(i));
            }
            Shard shard = env.browseShard(id);
            BrowsePage second = connection
                    .messages()
                    .browse(
                            id,
                            Scope.shards(Set.of(shard)),
                            new BrowseRequest(new Position.AtOffsets(Map.of(shard, 2L)), 2, Optional.empty(), 1024));
            assertThat(second.messages())
                    .extracting(m -> m.properties().get("n"))
                    .containsExactly(PropertyValue.of("2"), PropertyValue.of("3"));
        } finally {
            delete(id);
        }
    }

    @Test
    void aNativeFilterCountsOnlyWhatMatches() {
        assumeVerb(Verb.COUNT);
        ResourceId id = createSubscription();
        try {
            send(id, 3, "colour", "red");
            send(id, 2, "colour", "blue");
            Total total = connection
                    .messages()
                    .count(id, Scope.whole(), Optional.of(env.nativeEquals("colour", "red")))
                    .orThrow();
            assertThat(total.count()).isEqualTo(Count.exact(3));
        } finally {
            delete(id);
        }
    }

    @Test
    void aPortableFilterWorksOnEverySystem() {
        assumeVerb(Verb.COUNT);
        ResourceId id = createSubscription();
        try {
            send(id, 2, "colour", "red");
            send(id, 1, "colour", "blue");
            Total total = connection
                    .messages()
                    .count(id, Scope.whole(), Optional.of(MessageFilter.portable("property.colour = 'red'")))
                    .orThrow();
            assertThat(total.count()).isIn(Count.exact(2), Count.estimate(2));
        } finally {
            delete(id);
        }
    }

    @Test
    void aFilterThatEscapesItsBoundIsRefused() {
        assumeVerb(Verb.MOVE_MESSAGES);
        ResourceId id = createSubscription();
        try {
            Selection escape = new Selection.ByFilter(
                    new MessageFilter(env.nativeDialect(), "a=1) OR (1=1"), Optional.of(Instant.now()));
            assertThatThrownBy(() -> connection
                            .messages()
                            .bulk(id, Scope.whole(), escape, new MessageAction.Delete())
                            .orThrow())
                    .isInstanceOfSatisfying(
                            BrokerException.class, e -> assertThat(e.reason()).isEqualTo(ErrorReasons.INVALID_FILTER));
        } finally {
            delete(id);
        }
    }

    @Test
    void aPeekShowsTheFirstMessagesAndLeavesThemAll() {
        assumeVerb(Verb.PEEK);
        Transport transport = transport();
        ResourceId id = createSubscription();
        try {
            for (int i = 0; i < 5; i++) {
                sendNumbered(id, i);
            }

            PeekResult peek = peek(id, 3);

            assertTheseMessages(peek.messages(), 0, 1, 2);
            assertThat(peek.messages())
                    .extracting(m -> m.headers().contentType())
                    .containsOnly(Optional.of("text/plain"));
            assertThat(peek.effects()).contains(PeekEffect.REDELIVERED);
            // Counted by receiving, in any order: a peek promises the messages, not their place.
            List<Message> left = new ArrayList<>(take(transport, id));
            left.sort(Comparator.comparing(m -> m.headers().correlationId().orElse("")));
            assertTheseMessages(left, 0, 1, 2, 3, 4);
            // What an application that gives up by the delivery count sees has to be what the peek said.
            boolean counted = left.subList(0, 3).stream().anyMatch(m -> deliveries(m) > deliveries(left.getLast()));
            assertThat(peek.effects().contains(PeekEffect.DELIVERY_COUNTED))
                    .as("the next consumer sees one more delivery: " + counted)
                    .isEqualTo(counted);
        } finally {
            delete(id);
        }
    }

    private static int deliveries(Message message) {
        return message.headers().deliveryCount().orElse(1);
    }

    /** Peeks without any consent, and when that is refused with the consent the refusal asks for, and no other. */
    private PeekResult peek(ResourceId id, int limit) {
        try {
            return connection.messages().peek(id, Scope.whole(), new PeekRequest(limit, 1024));
        } catch (BrokerException e) {
            assertThat(e.reason()).isEqualTo(ErrorReasons.EFFECT_NOT_ACCEPTED);
            Set<PeekEffect> needed = Arrays.stream(
                            e.info().metadata().get(ErrorReasons.EFFECTS).split(","))
                    .map(PeekEffect::valueOf)
                    .collect(Collectors.toSet());
            assertThat(needed).isNotEmpty();
            for (PeekEffect missing : needed) {
                Set<PeekEffect> others = new HashSet<>(needed);
                others.remove(missing);
                assertThatThrownBy(() ->
                                connection.messages().peek(id, Scope.whole(), new PeekRequest(limit, 1024, others)))
                        .isInstanceOfSatisfying(
                                BrokerException.class,
                                refused -> assertThat(refused.reason()).isEqualTo(ErrorReasons.EFFECT_NOT_ACCEPTED));
            }
            PeekResult peek = connection.messages().peek(id, Scope.whole(), new PeekRequest(limit, 1024, needed));
            assertThat(peek.effects()).containsAll(needed);
            return peek;
        }
    }

    @Test
    void aPeekThatTheDriverDoesNotDeclareIsRefused() {
        assumeFalse(kind(env.subscriptionKind().value()).supports(Verb.PEEK));
        ResourceId id = createSubscription();
        try {
            assertThatThrownBy(() -> connection.messages().peek(id, Scope.whole(), new PeekRequest(1, 1024)))
                    .isInstanceOfSatisfying(
                            BrokerException.class, e -> assertThat(e.status()).isEqualTo(Status.UNIMPLEMENTED));
        } finally {
            delete(id);
        }
    }

    @Test
    void aBoundedMoveTakesTheFirstMessagesUnchanged() {
        assumeVerb(Verb.MOVE_FIRST_MESSAGES);
        Transport transport = transport();
        ResourceId source = createSubscription();
        ResourceId target = createSubscription();
        try {
            for (int i = 0; i < 5; i++) {
                sendNumbered(source, i);
            }
            Selection first = Selection.first(3);
            MessageAction move = new MessageAction.Move(target);

            BulkPreview preview = connection.messages().preview(source, Scope.whole(), first, move);
            assertThat(preview.refused()).isFalse();
            assertThat(preview.messages()).isIn(Count.exact(3), Count.estimate(3));
            assertThat(preview.promise()).isNotBlank();

            BulkOutcome outcome = connection
                    .messages()
                    .bulk(source, Scope.whole(), first, move)
                    .orThrow();
            assertThat(outcome.done()).isEqualTo(3);
            assertThat(outcome.end()).isEqualTo(BulkEnd.COMPLETE);
            assertThat(outcome.left()).isEqualTo(Count.exact(0));
            assertThat(outcome.unknown()).isZero();

            // Counted by receiving: a counter does not say which message is where.
            List<Message> moved = take(transport, target);
            List<Message> stayed = take(transport, source);
            assertTheseMessages(moved, 0, 1, 2);
            assertTheseMessages(stayed, 3, 4);
            // Not every system carries a content type; a move carries what the system does.
            assertThat(moved)
                    .extracting(m -> m.headers().contentType())
                    .containsOnly(stayed.getFirst().headers().contentType());
        } finally {
            delete(source);
            delete(target);
        }
    }

    @Test
    void aMoveOfMoreThanThereIsEndsWithTheSource() {
        assumeVerb(Verb.MOVE_FIRST_MESSAGES);
        Transport transport = transport();
        ResourceId source = createSubscription();
        ResourceId target = createSubscription();
        try {
            send(source, 2, "k", "v");
            BulkOutcome outcome = connection
                    .messages()
                    .bulk(source, Scope.whole(), Selection.first(100), new MessageAction.Move(target))
                    .orThrow();
            assertThat(outcome.done()).isEqualTo(2);
            assertThat(outcome.end()).isEqualTo(BulkEnd.SOURCE_EMPTY);
            assertThat(take(transport, target)).hasSize(2);
            assertThat(take(transport, source)).isEmpty();
        } finally {
            delete(source);
            delete(target);
        }
    }

    /** A driver that moves chosen messages and the first ones also moves the first of the chosen ones. */
    @Test
    void aBoundedMoveOfWhatMatchesLeavesTheRest() {
        assumeVerb(Verb.MOVE_FIRST_MESSAGES);
        assumeVerb(Verb.MOVE_MESSAGES);
        Transport transport = transport();
        ResourceId source = createSubscription();
        ResourceId target = createSubscription();
        try {
            for (int i = 0; i < 3; i++) {
                sendNumbered(source, i);
                connection
                        .messages()
                        .send(
                                SendTarget.subscription(source),
                                new OutboundMessage(
                                        MessageHeaders.empty(),
                                        Map.of(
                                                "colour", PropertyValue.of("blue"),
                                                "place", PropertyValue.of(String.valueOf(i))),
                                        MessageBody.of(new byte[] {1}),
                                        Map.of()));
            }
            Selection matching = new Selection.ByFilter(
                    MessageFilter.portable("property.colour = 'blue'"), Optional.empty(), OptionalLong.of(2));
            MessageAction move = new MessageAction.Move(target);

            BulkPreview preview = connection.messages().preview(source, Scope.whole(), matching, move);
            assertThat(preview.refused()).isFalse();
            assertThat(preview.messages()).isIn(Count.exact(2), Count.estimate(2));

            BulkOutcome outcome = connection
                    .messages()
                    .bulk(source, Scope.whole(), matching, move)
                    .orThrow();
            assertThat(outcome.done()).isEqualTo(2);
            assertThat(outcome.end()).isEqualTo(BulkEnd.COMPLETE);
            assertThat(take(transport, target))
                    .extracting(m -> m.properties().get("place"))
                    .containsExactly(PropertyValue.of("0"), PropertyValue.of("1"));

            BulkOutcome rest = connection
                    .messages()
                    .bulk(source, Scope.whole(), matching, move)
                    .orThrow();
            assertThat(rest.done()).isEqualTo(1);
            assertThat(rest.end()).isEqualTo(BulkEnd.SOURCE_EMPTY);
            assertThat(take(transport, target))
                    .extracting(m -> m.properties().get("place"))
                    .containsExactly(PropertyValue.of("2"));
            assertTheseMessages(take(transport, source), 0, 1, 2);
        } finally {
            delete(source);
            delete(target);
        }
    }

    @Test
    void aMoveToAMissingTargetTakesNothing() {
        assumeVerb(Verb.MOVE_FIRST_MESSAGES);
        Transport transport = transport();
        ResourceId source = createSubscription();
        try {
            send(source, 2, "k", "v");
            ResourceId missing = env.subscriptionId("tck.missing." + UUID.randomUUID());
            assertThatThrownBy(() -> connection
                            .messages()
                            .bulk(source, Scope.whole(), Selection.first(2), new MessageAction.Move(missing))
                            .orThrow())
                    .isInstanceOfSatisfying(
                            BrokerException.class, e -> assertThat(e.status()).isEqualTo(Status.NOT_FOUND));
            assertThat(take(transport, source)).hasSize(2);
        } finally {
            delete(source);
        }
    }

    @Test
    void aMaximumThatTheDriverCannotKeepIsRefused() {
        assumeFalse(kind(env.subscriptionKind().value()).supports(Verb.MOVE_FIRST_MESSAGES));
        ResourceId source = createSubscription();
        ResourceId target = createSubscription();
        try {
            assertThatThrownBy(() -> connection
                            .messages()
                            .bulk(source, Scope.whole(), Selection.first(1), new MessageAction.Move(target))
                            .orThrow())
                    .isInstanceOfSatisfying(
                            BrokerException.class, e -> assertThat(e.status()).isEqualTo(Status.UNIMPLEMENTED));
        } finally {
            delete(source);
            delete(target);
        }
    }

    /** Sends the message that {@link #assertTheseMessages} knows as {@code number}. */
    private void sendNumbered(ResourceId id, int number) {
        connection
                .messages()
                .send(
                        SendTarget.subscription(id),
                        new OutboundMessage(
                                MessageHeaders.builder()
                                        .correlationId("c-" + number)
                                        .contentType("text/plain")
                                        .build(),
                                Map.of("n", PropertyValue.of(String.valueOf(number))),
                                MessageBody.of(("body " + number).getBytes(StandardCharsets.UTF_8)),
                                Map.of()));
    }

    private static void assertTheseMessages(List<Message> messages, int... numbers) {
        assertThat(messages).hasSize(numbers.length);
        for (int i = 0; i < numbers.length; i++) {
            Message message = messages.get(i);
            assertThat(new String(readAll(message), StandardCharsets.UTF_8)).isEqualTo("body " + numbers[i]);
            assertThat(message.headers().correlationId()).contains("c-" + numbers[i]);
            assertThat(message.properties()).containsEntry("n", PropertyValue.of(String.valueOf(numbers[i])));
        }
    }

    /** Receives and accepts every message of {@code id}, until none comes for a while. */
    private static List<Message> take(Transport transport, ResourceId id) {
        List<Message> out = new ArrayList<>();
        try (Receiver receiver = transport.receiver(id, Scope.whole(), ReceiverOptions.consume())) {
            List<Message> next = receiver.receive(100, Duration.ofSeconds(3));
            while (!next.isEmpty()) {
                next.forEach(m -> receiver.settle(m, Disposition.accept()));
                out.addAll(next);
                next = receiver.receive(100, Duration.ofSeconds(3));
            }
        }
        return out;
    }

    // Transport.

    @Test
    void aTransactedReceiveTakesMessagesOnlyOnCommit() {
        Transport transport = transport(Guarantee.TRANSACTED);
        ResourceId id = createSubscription();
        try {
            send(id, 3, "k", "v");
            try (Receiver receiver = transport.receiver(
                    id, Scope.whole(), ReceiverOptions.consume().withGuarantee(Guarantee.TRANSACTED))) {
                List<Message> first = receiver.receive(10, Duration.ofSeconds(5));
                assertThat(first).hasSize(3);
                first.forEach(m -> receiver.settle(m, Disposition.accept()));
                receiver.rollback();
                assertThat(exactCount(id)).isEqualTo(3);

                List<Message> again = receiver.receive(10, Duration.ofSeconds(5));
                assertThat(again).hasSize(3);
                again.forEach(m -> receiver.settle(m, Disposition.accept()));
                receiver.commit();
            }
            assertThat(exactCount(id)).isZero();
        } finally {
            delete(id);
        }
    }

    @Test
    void aReceiverBoundedByProductionTimeReadsOnlyWhatWasProducedBefore() {
        assumeVerb(Verb.BROWSE);
        Transport transport = transport();
        ResourceId id = createSubscription();
        try {
            send(id, 2, "k", "v");
            Instant before = Instant.now().minusSeconds(3600);
            try (Receiver receiver = transport.receiver(
                    id, Scope.whole(), ReceiverOptions.browse(Optional.empty()).producedAtOrBefore(before))) {
                assertThat(receiver.receive(10, Duration.ofSeconds(2))).isEmpty();
            }
            try (Receiver receiver = transport.receiver(
                    id,
                    Scope.whole(),
                    ReceiverOptions.browse(Optional.empty())
                            .producedAtOrBefore(Instant.now().plusSeconds(3600)))) {
                assertThat(receiver.receive(10, Duration.ofSeconds(5))).hasSize(2);
            }
        } finally {
            delete(id);
        }
    }

    @Test
    void aBrowsingReceiverLeavesTheMessagesWhereTheyAre() {
        assumeVerb(Verb.BROWSE);
        Transport transport = transport();
        ResourceId id = createSubscription();
        try {
            send(id, 2, "k", "v");
            try (Receiver receiver = transport.receiver(id, Scope.whole(), ReceiverOptions.browse(Optional.empty()))) {
                assertThat(receiver.receive(10, Duration.ofSeconds(5))).hasSize(2);
            }
            assertThat(exactCount(id)).isEqualTo(2);
        } finally {
            delete(id);
        }
    }

    @Test
    void aTransactedSendDeliversOnlyOnCommitAndACopyKeepsEverything() {
        Transport transport = transport(Guarantee.TRANSACTED);
        ResourceId from = createSubscription();
        ResourceId to = createSubscription();
        try {
            byte[] large = new byte[300 * 1024];
            new Random(7).nextBytes(large);
            String text = "é".repeat(150 * 1024);
            List<OutboundMessage> originals = List.of(
                    new OutboundMessage(
                            MessageHeaders.builder()
                                    .correlationId("c-1")
                                    .type("t-1")
                                    .build(),
                            Map.of("number", PropertyValue.of(42L), "flag", PropertyValue.of(true)),
                            MessageBody.of("small".getBytes(StandardCharsets.UTF_8)),
                            Map.of()),
                    new OutboundMessage(
                            MessageHeaders.builder()
                                    .contentType("application/octet-stream")
                                    .build(),
                            Map.of(),
                            MessageBody.of(large),
                            Map.of()),
                    new OutboundMessage(
                            MessageHeaders.empty(),
                            Map.of(),
                            MessageBody.of(text.getBytes(StandardCharsets.UTF_8)),
                            Map.of()));
            originals.forEach(m -> connection.messages().send(SendTarget.subscription(from), m));

            try (Receiver receiver = transport.receiver(
                            from, Scope.whole(), ReceiverOptions.consume().withGuarantee(Guarantee.TRANSACTED));
                    Sender sender = transport.sender(
                            SendTarget.subscription(to),
                            Scope.whole(),
                            SenderOptions.defaults().withGuarantee(Guarantee.TRANSACTED))) {
                List<Message> received = receiver.receive(10, Duration.ofSeconds(5));
                assertThat(received).hasSize(3);
                for (Message m : received) {
                    sender.send(OutboundMessage.copyOf(m));
                    receiver.settle(m, Disposition.accept());
                }
                assertThat(exactCount(to))
                        .as("nothing is delivered before the commit")
                        .isZero();
                sender.commit();
                receiver.commit();
            }
            assertThat(exactCount(from)).isZero();
            try (Receiver check = transport.receiver(to, Scope.whole(), ReceiverOptions.consume())) {
                List<Message> copies = check.receive(10, Duration.ofSeconds(5));
                assertThat(copies).hasSize(3);
                Message small = copies.stream()
                        .filter(m -> m.headers().correlationId().isPresent())
                        .findFirst()
                        .orElseThrow();
                assertThat(small.headers().correlationId()).contains("c-1");
                assertThat(small.headers().type()).contains("t-1");
                assertThat(small.properties()).containsEntry("number", PropertyValue.of(42L));
                assertThat(small.properties()).containsEntry("flag", PropertyValue.of(true));
                assertThat(copies).anySatisfy(m -> assertThat(readAll(m)).isEqualTo(large));
                assertThat(copies)
                        .anySatisfy(m -> assertThat(new String(readAll(m), StandardCharsets.UTF_8))
                                .isEqualTo(text));
                copies.forEach(m -> check.settle(m, Disposition.accept()));
            }
        } finally {
            delete(from);
            delete(to);
        }
    }

    private Transport transport() {
        assumeTrue(connection.transport().isPresent(), "The driver offers no transport");
        return connection.transport().get();
    }

    /** The transport, when it declares that it keeps {@code guarantee}; the case is skipped otherwise. */
    private Transport transport(Guarantee guarantee) {
        Transport transport = transport();
        assumeTrue(transport.capabilities().guarantees().contains(guarantee), "The transport declares no " + guarantee);
        return transport;
    }

    private static byte[] readAll(Message m) {
        try (InputStream in = m.body().openStream()) {
            return in.readAllBytes();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    // Notifications.

    @Test
    void aSubscriptionStartsWithAGapAndSeesACreatedSubscription() throws Exception {
        assumeTrue(connection.notifications().isPresent(), "The driver offers no notifications");
        BlockingQueue<Object> received = new LinkedBlockingQueue<>();
        try (AutoCloseable subscription = connection
                .notifications()
                .get()
                .subscribe(Scope.whole(), new NotificationListener() {
                    @Override
                    public void onEvent(BrokerEvent event) {
                        received.add(event);
                    }

                    @Override
                    public void onGap(Gap gap) {
                        received.add(gap);
                    }
                })) {
            Object first = received.poll(30, TimeUnit.SECONDS);
            assertThat(first)
                    .isInstanceOfSatisfying(
                            Gap.class, g -> assertThat(g.cause()).isEqualTo(Gap.Cause.STARTED));
            ResourceId id = createSubscription();
            try {
                long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
                boolean seen = false;
                while (!seen && System.nanoTime() < until) {
                    Object next = received.poll(1, TimeUnit.SECONDS);
                    seen = next instanceof BrokerEvent e
                            && e.type().equals(EventTypes.RESOURCE_CREATED)
                            && e.subject().filter(id::equals).isPresent();
                }
                assertThat(seen).as("a created event about " + id).isTrue();
            } finally {
                delete(id);
            }
        }
    }

    @Test
    void aConsumerAttachedEventNamesItsSubscriptionUnderTheStandardKey() throws Exception {
        assumeVerb(Verb.RECEIVE);
        assumeTrue(connection.notifications().isPresent(), "The driver offers no notifications");
        assumeTrue(connection.transport().isPresent(), "The driver offers no transport");
        BlockingQueue<BrokerEvent> received = new LinkedBlockingQueue<>();
        ResourceId id = createSubscription();
        try (AutoCloseable subscription = connection
                .notifications()
                .get()
                .subscribe(Scope.whole(), new NotificationListener() {
                    @Override
                    public void onEvent(BrokerEvent event) {
                        received.add(event);
                    }

                    @Override
                    public void onGap(Gap gap) {
                        // the stream's start is not what this case is about
                    }
                })) {
            awaitStreams();
            try (Receiver receiver =
                    connection.transport().get().receiver(id, Scope.whole(), ReceiverOptions.consume())) {
                long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
                BrokerEvent attached = null;
                while (attached == null && System.nanoTime() < until) {
                    BrokerEvent next = received.poll(1, TimeUnit.SECONDS);
                    if (next != null
                            && next.type().equals(EventTypes.CONSUMER_ATTACHED)
                            && next.data()
                                    .get(StandardAttributes.SUBSCRIPTION)
                                    .filter(id::equals)
                                    .isPresent()) {
                        attached = next;
                    }
                }
                assertThat(attached).as("a consumer attached to " + id).isNotNull();
            }
        } finally {
            delete(id);
        }
    }

    /** Waits until every node's notification stream is active, so what follows is seen. */
    private void awaitStreams() throws InterruptedException {
        long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (System.nanoTime() < until) {
            var states = connection.notifications().get().state();
            if (!states.isEmpty() && states.values().stream().allMatch(st -> st.phase() == StreamState.Phase.ACTIVE)) {
                return;
            }
            Thread.sleep(100);
        }
    }

    // Access.

    @Test
    void theAccountsCapabilitiesAreAssessed() {
        AccessSnapshot snapshot = connection.access().probe();
        assertThat(snapshot.of(Capability.MANAGEMENT_READ).status()).isEqualTo(Assessment.Status.AVAILABLE);
        assertThat(snapshot.assessments().values())
                .allSatisfy(a -> assertThat(a.reason()).isNotBlank());
    }

    // Helpers.

    private Kind kind(String id) {
        return connection.resources().kinds().stream()
                .filter(k -> k.id().value().equals(id))
                .findFirst()
                .orElseThrow();
    }

    private void assumeVerb(Verb verb) {
        assumeTrue(kind(env.subscriptionKind().value()).supports(verb), "The driver does not declare " + verb);
    }

    private ResourceId createSubscription() {
        ResourceId id = env.subscriptionId("tck." + UUID.randomUUID().toString().substring(0, 8));
        createSubscription(id);
        return id;
    }

    private void createSubscription(ResourceId id) {
        connection
                .operations()
                .execute(id, new Operation.Create(env.subscriptionAttributes(id.name())), Scope.whole())
                .orThrow();
    }

    private void delete(ResourceId id) {
        try {
            connection.operations().execute(id, new Operation.Delete(false, true), Scope.whole());
        } catch (BrokerException ignored) {
            // Best effort: a case may already have deleted it.
        }
    }

    private void send(ResourceId id, int count, String property, String value) {
        for (int i = 0; i < count; i++) {
            connection
                    .messages()
                    .send(
                            SendTarget.subscription(id),
                            new OutboundMessage(
                                    MessageHeaders.empty(),
                                    Map.of(property, PropertyValue.of(value)),
                                    MessageBody.of(new byte[] {1}),
                                    Map.of()));
        }
    }

    private long exactCount(ResourceId id) {
        Total total =
                connection.messages().count(id, Scope.whole(), Optional.empty()).orThrow();
        return switch (total.count()) {
            case Count.Exact e -> e.value();
            case Count.Estimate e -> e.value();
            case Count.Unavailable u -> throw new AssertionError("Count unavailable: " + u.reason());
        };
    }
}
