package io.github.sudoitir.openbroker.kafka.connect;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assumptions.assumeThat;

import io.github.sudoitir.openbroker.BrokerDrivers;
import io.github.sudoitir.openbroker.BrokerException;
import io.github.sudoitir.openbroker.ClusterConnection;
import io.github.sudoitir.openbroker.ConnectOptions;
import io.github.sudoitir.openbroker.ConnectRequest;
import io.github.sudoitir.openbroker.CredentialSource;
import io.github.sudoitir.openbroker.ErrorReasons;
import io.github.sudoitir.openbroker.Status;
import io.github.sudoitir.openbroker.access.Assessment;
import io.github.sudoitir.openbroker.kafka.KafkaDriver;
import io.github.sudoitir.openbroker.kafka.KafkaOptions;
import io.github.sudoitir.openbroker.kafka.KafkaTestCluster;
import io.github.sudoitir.openbroker.messaging.Count;
import io.github.sudoitir.openbroker.operation.Precondition;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Predicate;
import java.util.function.Supplier;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/** The connector catalog against a real Kafka Connect worker (the Apache Kafka image's distributed mode). */
class KafkaConnectIT {

    private static final String SINK = "org.apache.kafka.connect.file.FileStreamSinkConnector";
    private static final String MIRROR = "org.apache.kafka.connect.mirror.MirrorSourceConnector";
    private static final String SECRET = "hunter2";

    private static KafkaTestCluster kafka;
    private static ConnectWorker worker;
    private static BrokerDrivers drivers;
    private static ClusterConnection connection;
    private static ConnectCatalog catalog;
    private static final HttpClient RAW = HttpClient.newHttpClient();

    @BeforeAll
    static void start() {
        kafka = KafkaTestCluster.shared();
        assumeThat(kafka.zookeeperMode())
                .as("the worker joins a KRaft cluster's internal listener")
                .isFalse();
        worker = new ConnectWorker(kafka);
        drivers = BrokerDrivers.load();
        connection = connect(drivers, kafka, Map.of(KafkaOptions.CONNECT_URL, worker.url()));
        catalog = connection.unwrap(ConnectCatalog.class).orElseThrow();
    }

    @AfterAll
    static void stop() {
        if (connection != null) {
            connection.close();
        }
        if (drivers != null) {
            drivers.close();
        }
        if (worker != null) {
            worker.close();
        }
    }

    private static ClusterConnection connect(
            BrokerDrivers drivers, KafkaTestCluster kafka, Map<String, String> options) {
        return drivers.connect(new ConnectRequest(
                KafkaDriver.SYSTEM,
                kafka.spec().withOptions(options),
                CredentialSource.none(),
                ConnectOptions.defaults()));
    }

    private static Map<String, String> sink(String topics) {
        return Map.of("connector.class", SINK, "topics", topics, "file", "/tmp/" + System.nanoTime() + ".txt");
    }

    private static String unique(String prefix) {
        return prefix + "-" + Long.toHexString(System.nanoTime());
    }

    /** What Connect itself returns for a connector's settings: secrets in clear. */
    private static String rawConfig(String name) throws IOException, InterruptedException {
        HttpResponse<String> response = RAW.send(
                HttpRequest.newBuilder(URI.create(worker.url() + "/connectors/" + name + "/config"))
                        .build(),
                HttpResponse.BodyHandlers.ofString());
        return response.body();
    }

    private static <T> T eventually(Supplier<T> read, Predicate<T> settled) {
        long until = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        T value = read.get();
        while (!settled.test(value) && System.nanoTime() < until) {
            try {
                Thread.sleep(200);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return value;
            }
            value = read.get();
        }
        return value;
    }

    private static List<String> names(Connectors connectors) {
        return connectors.items().stream().map(Connector::name).toList();
    }

    /** The connector as the list shows it. Connect leaves one out until its first status is in. */
    private static Connector listed(String name) {
        return eventually(
                        () -> catalog.connectors(100).items().stream()
                                .filter(c -> c.name().equals(name))
                                .findFirst(),
                        Optional::isPresent)
                .orElseThrow();
    }

    /** The connector and every task of it are running; Connect reports the connector first and its tasks a moment later. */
    private static boolean allRunning(Connector connector) {
        return connector.state() == ConnectorState.RUNNING
                && !connector.tasks().isEmpty()
                && connector.tasks().stream().allMatch(task -> task.state() == ConnectorState.RUNNING);
    }

    private static Connector create(String name, Map<String, String> config) {
        ConnectorPreview preview = catalog.previewCreate(name, config);
        assertThat(preview.valid()).as(preview.errors().toString()).isTrue();
        return catalog.create(
                name, config, Precondition.ifMatch(preview.preview().etag()));
    }

    private static void remove(String name) {
        try {
            catalog.delete(name, Precondition.none());
        } catch (BrokerException _) {
            // Already gone.
        }
    }

    @Test
    void theWorkerBelongsToThisKafkaCluster() {
        Assessment assessment = catalog.capability();
        assertThat(assessment.status()).as(assessment.reason()).isEqualTo(Assessment.Status.AVAILABLE);
    }

    @Test
    void pluginsListTheInstalledConnectors() {
        assertThat(catalog.plugins())
                .anySatisfy(plugin -> {
                    assertThat(plugin.className()).isEqualTo(SINK);
                    assertThat(plugin.type()).isEqualTo(ConnectorType.SINK);
                })
                .anySatisfy(plugin -> assertThat(plugin.className()).isEqualTo(MIRROR));
    }

    @Test
    void anInvalidCreateIsPreviewedAsInvalidAndWritesNothing() {
        String name = unique("invalid");
        ConnectorPreview preview = catalog.previewCreate(name, Map.of("connector.class", SINK, "file", "/tmp/x.txt"));
        assertThat(preview.valid()).isFalse();
        assertThat(preview.errors()).isNotEmpty();
        assertThatThrownBy(() -> catalog.connector(name))
                .isInstanceOfSatisfying(
                        BrokerException.class, e -> assertThat(e.status()).isEqualTo(Status.NOT_FOUND));
    }

    @Test
    void aConnectorIsCreatedOnItsPreviewReadsBackAndIsNeverReplaced() {
        String name = unique("sink");
        Map<String, String> config = sink("orders,payments");
        try {
            ConnectorPreview preview = catalog.previewCreate(name, config);
            assertThat(preview.valid()).isTrue();
            assertThat(preview.topics()).containsExactly("orders", "payments");
            assertThat(preview.changes())
                    .allSatisfy(change -> assertThat(change.kind()).isEqualTo(ConfigChange.Kind.ADDED));
            Connector created = catalog.create(
                    name, config, Precondition.ifMatch(preview.preview().etag()));
            assertThat(created.name()).isEqualTo(name);
            assertThat(created.type()).isEqualTo(ConnectorType.SINK);
            assertThat(created.plugin()).isEqualTo(SINK);

            Connector running = eventually(() -> catalog.connector(name), KafkaConnectIT::allRunning);
            assertThat(running.state()).isEqualTo(ConnectorState.RUNNING);
            assertThat(running.tasks())
                    .isNotEmpty()
                    .allSatisfy(task -> assertThat(task.state()).isEqualTo(ConnectorState.RUNNING));

            assertThat(eventually(() -> names(catalog.connectors(100)), names -> names.contains(name)))
                    .contains(name);
            assertThat(catalog.previewCreate(name, config).valid()).isFalse();
            assertThatThrownBy(() -> catalog.create(name, config, Precondition.none()))
                    .isInstanceOfSatisfying(BrokerException.class, e -> {
                        assertThat(e.status()).isEqualTo(Status.ALREADY_EXISTS);
                        assertThat(e.info().reason()).isEqualTo(ErrorReasons.RESOURCE_EXISTS);
                    });
        } finally {
            remove(name);
        }
    }

    @Test
    void aSecretIsMaskedOnEveryReadWhileConnectReturnsItInClear() throws Exception {
        String name = unique("secret");
        Map<String, String> config = new HashMap<>(sink("t1"));
        config.put("db.password", SECRET);
        try {
            create(name, config);
            assertThat(rawConfig(name)).as("Connect itself returns it in clear").contains(SECRET);

            Connector one = catalog.connector(name);
            assertThat(one.config()).containsEntry("db.password", new ConfigValue.Masked());
            assertThat(one.config()).containsEntry("topics", new ConfigValue.Plain("t1"));
            assertThat(one.toString()).doesNotContain(SECRET);

            Connector listed = listed(name);
            assertThat(listed.config()).containsEntry("db.password", new ConfigValue.Masked());
            assertThat(listed.toString()).doesNotContain(SECRET);

            ConnectorPreview preview = catalog.previewUpdate(name, ConfigEdit.set(Map.of("topics", "t2")));
            assertThat(preview.toString()).doesNotContain(SECRET);
        } finally {
            remove(name);
        }
    }

    @Test
    void aCreateOfAClassTheWorkerDoesNotHaveIsInvalidAndLeaksNothing() {
        assertThatThrownBy(() -> catalog.previewCreate(
                        unique("nope"),
                        Map.of("connector.class", "no.such.Connector", "db.token", SECRET, "topics", "t")))
                .isInstanceOfSatisfying(BrokerException.class, e -> {
                    assertThat(e.status()).as(e.getMessage()).isEqualTo(Status.INVALID_ARGUMENT);
                    assertThat(e.getMessage()).contains("no.such.Connector").doesNotContain(SECRET);
                });
    }

    @Test
    void aConnectorGivenByAShortAliasIsStillTypedByItsPlugin() {
        String name = unique("alias");
        Map<String, String> config = new HashMap<>();
        config.put("connector.class", "MirrorSource");
        config.put("source.cluster.alias", "a");
        config.put("target.cluster.alias", "b");
        config.put("source.cluster.bootstrap.servers", kafka.bootstrapServers());
        config.put("topics", "t");
        // Typed PASSWORD by the plugin; no word in the name says so.
        config.put("ssl.keystore.key", SECRET);
        try {
            catalog.create(name, config, Precondition.none());
            assertThat(catalog.connector(name).config()).containsEntry("ssl.keystore.key", new ConfigValue.Masked());
            assertThat(catalog.connector(name).toString()).doesNotContain(SECRET);
            Connector listed = listed(name);
            assertThat(listed.config()).containsEntry("ssl.keystore.key", new ConfigValue.Masked());
            assertThat(listed.toString()).doesNotContain(SECRET);
            ConnectorPreview preview = catalog.previewUpdate(name, ConfigEdit.set(Map.of("topics", "t2")));
            assertThat(preview.valid()).isTrue();
            assertThat(preview.toString()).doesNotContain(SECRET);
        } finally {
            remove(name);
        }
    }

    @Test
    void aSettingThePluginTypesAsAPasswordIsMaskedEvenWhenItsNameSaysNothing() {
        // ssl.keystore.key is typed PASSWORD by the mirror connector; no word in its name says so.
        assertThat(Sensitivity.sensitiveName("ssl.keystore.key")).isFalse();
        ConnectorPreview preview = catalog.previewCreate(
                unique("typed"),
                Map.of(
                        "connector.class", MIRROR,
                        "source.cluster.alias", "a",
                        "target.cluster.alias", "b",
                        "ssl.keystore.key", SECRET,
                        "topics", "t"));
        assertThat(preview.changes())
                .filteredOn(change -> change.key().equals("ssl.keystore.key"))
                .singleElement()
                .satisfies(change -> assertThat(change.after()).contains(new ConfigValue.Masked()));
        assertThat(preview.toString()).doesNotContain(SECRET);
    }

    @Test
    void anUpdateMergesTheEditSoAnUnchangedSecretIsNeverRetyped() throws Exception {
        String name = unique("update");
        Map<String, String> config = new HashMap<>(sink("a"));
        config.put("db.password", SECRET);
        try {
            create(name, config);
            eventually(() -> catalog.connector(name), KafkaConnectIT::allRunning);
            ConnectorPreview preview = catalog.previewUpdate(name, ConfigEdit.set(Map.of("topics", "a,b")));
            assertThat(preview.valid()).isTrue();
            assertThat(preview.preview().etag())
                    .isEqualTo(catalog.connector(name).etag());
            assertThat(preview.changes()).singleElement().satisfies(change -> {
                assertThat(change.key()).isEqualTo("topics");
                assertThat(change.kind()).isEqualTo(ConfigChange.Kind.CHANGED);
                assertThat(change.before()).contains(new ConfigValue.Plain("a"));
                assertThat(change.after()).contains(new ConfigValue.Plain("a,b"));
            });

            Connector updated = catalog.update(
                    name,
                    ConfigEdit.set(Map.of("topics", "a,b")),
                    Precondition.ifMatch(preview.preview().etag()));
            assertThat(updated.config()).containsEntry("topics", new ConfigValue.Plain("a,b"));
            assertThat(rawConfig(name)).contains(SECRET).contains("a,b");
        } finally {
            remove(name);
        }
    }

    @Test
    void aSecretChangedByTheEditShowsAsChangedNeverAsItsValue() {
        String name = unique("rotate");
        Map<String, String> config = new HashMap<>(sink("a"));
        config.put("db.password", SECRET);
        try {
            create(name, config);
            ConnectorPreview rotate =
                    catalog.previewUpdate(name, ConfigEdit.set(Map.of("db.password", SECRET + "-new")));
            assertThat(rotate.changes()).singleElement().satisfies(change -> {
                assertThat(change.kind()).isEqualTo(ConfigChange.Kind.CHANGED);
                assertThat(change.before()).contains(new ConfigValue.Masked());
                assertThat(change.after()).contains(new ConfigValue.Masked());
            });
            // A secret in the edit is changed whatever it is set to: comparing it would tell a caller whether a guess
            // is right.
            ConnectorPreview same = catalog.previewUpdate(name, ConfigEdit.set(Map.of("db.password", SECRET)));
            assertThat(same.changes())
                    .singleElement()
                    .satisfies(change -> assertThat(change.kind()).isEqualTo(ConfigChange.Kind.CHANGED));
            assertThat(rotate.toString()).doesNotContain(SECRET);
        } finally {
            remove(name);
        }
    }

    @Test
    void anInvalidUpdateIsPreviewedWithItsErrorAndAStaleEtagIsRefused() {
        String name = unique("stale");
        try {
            create(name, sink("a"));
            ConnectorPreview bad = catalog.previewUpdate(name, ConfigEdit.set(Map.of("tasks.max", "many")));
            assertThat(bad.valid()).isFalse();
            assertThat(bad.errors()).anySatisfy(error -> assertThat(error.key()).isEqualTo("tasks.max"));

            String etag = catalog.previewUpdate(name, ConfigEdit.set(Map.of("topics", "b")))
                    .preview()
                    .etag();
            catalog.update(name, ConfigEdit.set(Map.of("topics", "c")), Precondition.none());
            assertThatThrownBy(() ->
                            catalog.update(name, ConfigEdit.set(Map.of("topics", "b")), Precondition.ifMatch(etag)))
                    .isInstanceOfSatisfying(BrokerException.class, e -> {
                        assertThat(e.status()).isEqualTo(Status.FAILED_PRECONDITION);
                        assertThat(e.info().reason()).isEqualTo(ErrorReasons.PRECONDITION_FAILED);
                    });
            assertThat(catalog.connector(name).config()).containsEntry("topics", new ConfigValue.Plain("c"));
        } finally {
            remove(name);
        }
    }

    @Test
    void aConnectorIsPausedResumedAndRestartedOnItsPreview() {
        String name = unique("control");
        try {
            create(name, sink("a"));
            eventually(() -> catalog.connector(name), KafkaConnectIT::allRunning);

            ConnectorPreview pause = catalog.previewControl(name, new ConnectorControl.Pause());
            assertThat(pause.preview().estimate().count()).isEqualTo(Count.exact(1));
            catalog.control(
                    name,
                    new ConnectorControl.Pause(),
                    Precondition.ifMatch(pause.preview().etag()));
            assertThat(eventually(() -> catalog.connector(name), c -> c.state() == ConnectorState.PAUSED)
                            .state())
                    .isEqualTo(ConnectorState.PAUSED);

            ConnectorPreview resume = catalog.previewControl(name, new ConnectorControl.Resume());
            catalog.control(
                    name,
                    new ConnectorControl.Resume(),
                    Precondition.ifMatch(resume.preview().etag()));
            assertThat(eventually(() -> catalog.connector(name), KafkaConnectIT::allRunning)
                            .state())
                    .isEqualTo(ConnectorState.RUNNING);

            ConnectorPreview onlyFailed = catalog.previewControl(name, new ConnectorControl.Restart(true, true));
            assertThat(onlyFailed.tasks()).isEmpty();
            ConnectorControl restart = new ConnectorControl.Restart(true, false);
            ConnectorPreview all = catalog.previewControl(name, restart);
            assertThat(all.tasks()).hasSize(1);
            catalog.control(name, restart, Precondition.ifMatch(all.preview().etag()));
            assertThat(eventually(() -> catalog.connector(name), KafkaConnectIT::allRunning)
                            .state())
                    .isEqualTo(ConnectorState.RUNNING);
        } finally {
            remove(name);
        }
    }

    @Test
    void aFailedTaskShowsItsTraceWithEverySecretScrubbed() {
        String name = unique("failing");
        Map<String, String> config = new HashMap<>(sink("a"));
        // The path names the secret, so the trace of the task that cannot open it names it too.
        config.put("file", "/no-such-dir/" + SECRET + "/out.txt");
        config.put("db.password", SECRET);
        try {
            create(name, config);
            Connector failed = eventually(
                    () -> catalog.connector(name),
                    c -> c.tasks().stream().anyMatch(task -> task.state() == ConnectorState.FAILED));
            assertThat(failed.tasks()).anySatisfy(task -> {
                assertThat(task.state()).isEqualTo(ConnectorState.FAILED);
                assertThat(task.trace()).isPresent();
                assertThat(task.trace().get().text()).doesNotContain(SECRET).contains("****");
            });
            // The secret is in the plain file path as well, which no rule can tell: only the trace is scrubbed of it.
            assertThat(failed.config()).containsEntry("db.password", new ConfigValue.Masked());
            assertThat(catalog.connectors(100).items().get(0).name())
                    .as("failed connectors come first")
                    .isEqualTo(name);
        } finally {
            remove(name);
        }
    }

    @Test
    void aConnectorIsDeletedOnItsPreviewAndThenGone() {
        String name = unique("delete");
        create(name, sink("a"));
        ConnectorPreview preview = catalog.previewDelete(name);
        assertThat(preview.effects()).singleElement().asString().contains("Connect keeps the offsets");
        catalog.delete(name, Precondition.ifMatch(preview.preview().etag()));
        assertThatThrownBy(() -> catalog.connector(name)).isInstanceOfSatisfying(BrokerException.class, e -> {
            assertThat(e.status()).isEqualTo(Status.NOT_FOUND);
            assertThat(e.info().reason()).isEqualTo(ErrorReasons.RESOURCE_GONE);
        });
        assertThatThrownBy(() -> catalog.previewControl(name, new ConnectorControl.Pause()))
                .isInstanceOfSatisfying(
                        BrokerException.class, e -> assertThat(e.status()).isEqualTo(Status.NOT_FOUND));
    }

    @Test
    void theConnectorsOfAnEmptyClusterAreEmptyAndALimitTruncates() {
        String first = unique("a");
        String second = unique("b");
        try {
            create(first, sink("a"));
            create(second, sink("a"));
            // Connect leaves a connector out of the list until its first status is in.
            Connectors one = eventually(() -> catalog.connectors(1), found -> found.total() >= 2);
            assertThat(one.items()).hasSize(1);
            assertThat(one.total()).isGreaterThanOrEqualTo(2);
            assertThat(one.truncated()).isTrue();
            assertThat(Set.copyOf(catalog.connectors(1000).items().stream()
                            .map(Connector::name)
                            .toList()))
                    .contains(first, second);
        } finally {
            remove(first);
            remove(second);
        }
    }

    @Test
    void aConnectionWithoutAUrlSaysSo() {
        try (ClusterConnection bare = connect(drivers, kafka, Map.of())) {
            ConnectCatalog none = bare.unwrap(ConnectCatalog.class).orElseThrow();
            assertThat(none.capability().status()).isEqualTo(Assessment.Status.UNAVAILABLE);
            assertThatThrownBy(() -> none.connectors(10))
                    .isInstanceOfSatisfying(
                            BrokerException.class, e -> assertThat(e.status()).isEqualTo(Status.INVALID_ARGUMENT));
            assertThat(List.of(bare.access().probe().of(ConnectCatalog.CONNECT).status()))
                    .containsExactly(Assessment.Status.UNAVAILABLE);
        }
    }

    @Test
    void anUnreachableWorkerIsUnknownNotUnavailable() {
        try (ClusterConnection dead = connect(drivers, kafka, Map.of(KafkaOptions.CONNECT_URL, "http://127.0.0.1:1"))) {
            ConnectCatalog catalog = dead.unwrap(ConnectCatalog.class).orElseThrow();
            assertThat(catalog.capability().status()).isEqualTo(Assessment.Status.UNKNOWN);
            assertThatThrownBy(() -> catalog.connectors(10))
                    .isInstanceOfSatisfying(
                            BrokerException.class, e -> assertThat(e.status()).isEqualTo(Status.UNAVAILABLE));
        }
    }

    @Test
    void anUnknownConnectorIsNotFound() {
        assertThatThrownBy(() -> catalog.connector("no-such-connector"))
                .isInstanceOfSatisfying(
                        BrokerException.class, e -> assertThat(e.status()).isEqualTo(Status.NOT_FOUND));
    }
}
