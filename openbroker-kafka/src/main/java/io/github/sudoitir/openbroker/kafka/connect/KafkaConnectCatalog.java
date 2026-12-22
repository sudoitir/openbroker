package io.github.sudoitir.openbroker.kafka.connect;

import io.github.sudoitir.openbroker.BrokerException;
import io.github.sudoitir.openbroker.CallScope;
import io.github.sudoitir.openbroker.Deadline;
import io.github.sudoitir.openbroker.Dispatch;
import io.github.sudoitir.openbroker.ErrorInfo;
import io.github.sudoitir.openbroker.ErrorReasons;
import io.github.sudoitir.openbroker.Status;
import io.github.sudoitir.openbroker.access.Assessment;
import io.github.sudoitir.openbroker.access.Remedy;
import io.github.sudoitir.openbroker.kafka.KafkaOptions;
import io.github.sudoitir.openbroker.kafka.admin.KafkaCluster;
import io.github.sudoitir.openbroker.kafka.internal.http.CappedHttp;
import io.github.sudoitir.openbroker.kafka.internal.http.CappedHttp.Redactor;
import io.github.sudoitir.openbroker.messaging.Count;
import io.github.sudoitir.openbroker.operation.AttributeChange;
import io.github.sudoitir.openbroker.operation.Estimate;
import io.github.sudoitir.openbroker.operation.EtagBasis;
import io.github.sudoitir.openbroker.operation.Precondition;
import io.github.sudoitir.openbroker.operation.PreconditionEnforcement;
import io.github.sudoitir.openbroker.operation.Preview;
import io.github.sudoitir.openbroker.support.Deadlines;
import java.net.URI;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;
import org.apache.kafka.clients.admin.DescribeClusterOptions;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;

/**
 * A Kafka Connect cluster through its REST interface. A preview writes nothing; an apply checks the preview's etag
 * first and writes only when it still matches. Connect returns secrets in clear, so every value is classified here and
 * a secret never leaves as anything but {@link ConfigValue.Masked}.
 */
public final class KafkaConnectCatalog implements ConnectCatalog {

    private static final Duration PROBE = Duration.ofSeconds(2);
    private static final int TRACE_CAP = 8192;
    private static final Duration INSTALLED_FOR = Duration.ofSeconds(2);
    private static final String NO_CLASS = "Failed to find any class that implements Connector";
    private static final Duration READ_BACK = Duration.ofSeconds(5);
    private static final Duration REBALANCE = Duration.ofSeconds(5);
    private static final Duration PAUSE = Duration.ofMillis(200);
    private static final String REBALANCING = "connect.rebalancing";
    private static final String NAME = "name";
    private static final String CONNECTOR_CLASS = "connector.class";
    private static final String CONNECTORS = "/connectors/";
    private static final String NOT_SET = "connect.url is not set on this connection.";
    private static final CappedHttp.Target TARGET =
            new CappedHttp.Target("the Connect cluster", "application/json", "application/json");
    private static final Remedy CREDENTIALS = new Remedy(
            "Give the connection the Connect cluster's credential as user:password.",
            "connect.credentials=user:password\n",
            "text/x-java-properties");

    private static final Remedy ENDPOINT = new Remedy(
            "Set connect.url to the Connect cluster's http or https URL without user information, and connect.credentials"
                    + " as user:password.",
            "connect.url=https://connect.example:8083\nconnect.credentials=user:password\n",
            "text/x-java-properties");

    private static final ObjectMapper JSON = JsonMapper.builder().build();

    private final KafkaCluster cluster;
    private final CappedHttp http = new CappedHttp();
    private final AtomicReference<Installed> installed = new AtomicReference<>();

    public KafkaConnectCatalog(KafkaCluster cluster) {
        this.cluster = cluster;
    }

    /** Releases the HTTP client. The connection calls this when it closes. */
    public void close() {
        http.close();
    }

    // ---- capability ----

    @Override
    public Assessment capability() {
        if (rawUrl().isEmpty()) {
            return Assessment.unavailable(NOT_SET, Optional.empty());
        }
        try {
            CappedHttp.Reply reply = send("GET", "/", null, false, PROBE, List.of());
            int status = reply.status();
            if (status == 401 || status == 403) {
                return Assessment.unavailable("The Connect cluster refused the credentials.", Optional.of(CREDENTIALS));
            }
            if (status < 200 || status >= 300) {
                return Assessment.unknown("The Connect cluster answered " + status + ".");
            }
            String theirs = json(reply).path("kafka_cluster_id").asString();
            if (theirs.isEmpty()) {
                return Assessment.available("The Connect cluster answered.");
            }
            String ours = clusterId();
            if (!theirs.equals(ours)) {
                return Assessment.unavailable(
                        "This Connect cluster serves another Kafka cluster (" + theirs + "), not this one (" + ours
                                + ").",
                        Optional.empty());
            }
            return Assessment.available("The Connect cluster answered and serves this Kafka cluster.");
        } catch (BrokerException e) {
            if (e.status() == Status.INVALID_ARGUMENT) {
                // The connection's own settings are wrong, which waiting does not fix.
                return Assessment.unavailable(e.getMessage(), Optional.of(ENDPOINT));
            }
            return Assessment.unknown(e.getMessage());
        }
    }

    private String clusterId() {
        return cluster.call(
                "connect.cluster-id",
                Optional.empty(),
                Deadlines.current(cluster.options()),
                (admin, await) ->
                        await.get(admin.describeCluster(new DescribeClusterOptions().timeoutMs(await.timeoutMs()))
                                .clusterId()));
    }

    // ---- reads ----

    @Override
    public Connectors connectors(int limit) {
        if (limit < 1) {
            throw refused(Status.INVALID_ARGUMENT, ErrorReasons.INVALID_ARGUMENT, "A limit is one or more.");
        }
        JsonNode all = json(ok(send("GET", "/connectors?expand=status&expand=info", null, false), false, List.of()));
        Map<String, Sensitivity> typing = new HashMap<>();
        List<Connector> found = new ArrayList<>();
        for (Map.Entry<String, JsonNode> entry : all.properties()) {
            JsonNode info = entry.getValue().path("info");
            Map<String, String> config = strings(info.path("config"));
            String plugin = config.getOrDefault(CONNECTOR_CLASS, "");
            Sensitivity sensitivity = typing.computeIfAbsent(plugin, this::typed);
            found.add(connector(
                    entry.getKey(),
                    config,
                    sensitivity,
                    Optional.of(entry.getValue().path("status")),
                    ConnectorType.of(info.path("type").asString()),
                    List.of(),
                    Optional.of("The list does not read topics; read the connector for them.")));
        }
        found.sort(Comparator.comparing((Connector c) -> c.state() != ConnectorState.FAILED && !anyFailed(c))
                .thenComparing(Connector::name));
        return new Connectors(found.subList(0, Math.min(limit, found.size())), found.size());
    }

    private static boolean anyFailed(Connector connector) {
        return connector.tasks().stream().anyMatch(task -> task.state() == ConnectorState.FAILED);
    }

    @Override
    public Connector connector(String name) {
        Current current = current(required(name));
        Sensitivity sensitivity = typed(current.plugin());
        Optional<JsonNode> status = current.status();
        List<String> topics = new ArrayList<>();
        Optional<String> note = topics(current.name(), topics, sensitivity.secrets(current.raw()));
        return connector(current.name(), current.raw(), sensitivity, status, current.type(), topics, note);
    }

    @Override
    public List<ConnectorPlugin> plugins() {
        JsonNode all = json(ok(send("GET", "/connector-plugins", null, false), false, List.of()));
        List<ConnectorPlugin> out = new ArrayList<>();
        for (JsonNode node : all) {
            out.add(new ConnectorPlugin(
                    node.path("class").asString(),
                    ConnectorType.of(node.path("type").asString()),
                    node.path("version").asString()));
        }
        out.sort(Comparator.comparing(ConnectorPlugin::className));
        return out;
    }

    /** The topics Connect has seen the connector use; the note says why there are none to report. */
    private Optional<String> topics(String name, List<String> into, List<String> secrets) {
        CappedHttp.Reply reply = send("GET", CONNECTORS + enc(name) + "/topics", null, false);
        if (reply.status() == 404) {
            return Optional.of("This Connect cluster does not track the topics a connector uses.");
        }
        if (reply.status() < 200 || reply.status() >= 300) {
            return Optional.of("The topics could not be read: " + message(reply, secrets));
        }
        JsonNode topics = json(reply).path(name).path("topics");
        topics.forEach(topic -> into.add(topic.asString()));
        into.sort(Comparator.naturalOrder());
        return Optional.empty();
    }

    private Connector connector(
            String name,
            Map<String, String> raw,
            Sensitivity sensitivity,
            Optional<JsonNode> status,
            ConnectorType listedType,
            List<String> topics,
            Optional<String> topicsNote) {
        String plugin = raw.getOrDefault(CONNECTOR_CLASS, "");
        List<String> secrets = sensitivity.secrets(raw);
        JsonNode state = status.orElse(JSON.createObjectNode());
        ConnectorState connectorState = status.isPresent()
                ? ConnectorState.of(state.path("connector").path("state").asString())
                : ConnectorState.UNASSIGNED;
        ConnectorType type = listedType != ConnectorType.UNKNOWN
                ? listedType
                : ConnectorType.of(state.path("type").asString());
        List<ConnectorTask> tasks = tasks(state.path("tasks"), secrets);
        Map<String, ConfigValue> config = new TreeMap<>();
        raw.forEach((key, value) -> config.put(key, sensitivity.classify(key, value)));
        return new Connector(
                name,
                type,
                plugin,
                connectorState,
                state.path("connector").path("worker_id").asString(),
                trace(state.path("connector").path("trace"), secrets),
                tasks,
                config,
                topics,
                topicsNote,
                ConnectEtags.of(name, type, plugin, raw, sensitivity, connectorState));
    }

    private List<ConnectorTask> tasks(JsonNode nodes, List<String> secrets) {
        List<ConnectorTask> out = new ArrayList<>();
        for (JsonNode node : nodes) {
            out.add(new ConnectorTask(
                    node.path("id").asInt(),
                    ConnectorState.of(node.path("state").asString()),
                    node.path("worker_id").asString(),
                    trace(node.path("trace"), secrets)));
        }
        out.sort(Comparator.comparingInt(ConnectorTask::id));
        return out;
    }

    private Optional<Trace> trace(JsonNode node, List<String> secrets) {
        String text = node.asString();
        if (text.isEmpty()) {
            return Optional.empty();
        }
        String scrubbed = redactor().apply(Sensitivity.scrub(text, secrets));
        boolean cut = scrubbed.length() > TRACE_CAP;
        return Optional.of(new Trace(cut ? scrubbed.substring(0, TRACE_CAP) : scrubbed, cut));
    }

    // ---- previews and writes ----

    @Override
    public ConnectorPreview previewCreate(String name, Map<String, String> config) {
        String connector = required(name);
        Map<String, String> body = createConfig(connector, config);
        String plugin = body.get(CONNECTOR_CLASS);
        Typing resolved = requireInstalled(plugin);
        Validation validation = validate(resolved.className(), body);
        List<ConfigError> errors = new ArrayList<>(validation.errors());
        if (exists(connector)) {
            errors.add(new ConfigError(NAME, "A connector named " + connector + " already exists."));
        }
        Sensitivity sensitivity = new Sensitivity(validation.passwords());
        List<ConfigChange> changes = new ArrayList<>();
        new TreeMap<>(config).forEach((key, value) -> changes.add(change(sensitivity, key, null, value, false)));
        ConnectorType type = pluginType(plugin);
        List<String> effects = List.of("Creates the " + type.name().toLowerCase(Locale.ROOT) + " connector " + connector
                + " (" + plugin + ") and starts its tasks.");
        List<String> topics = topicList(body.get("topics"));
        Count tasks = body.containsKey("tasks.max") && body.get("tasks.max").matches("\\d+")
                ? Count.estimate(Long.parseLong(body.get("tasks.max")))
                : Count.unavailable("Connect decides how many tasks start.");
        return new ConnectorPreview(
                preview(changes, new Estimate(tasks, "task"), ConnectEtags.absent(connector)),
                changes,
                errors,
                errors.isEmpty(),
                List.of(),
                topics,
                effects);
    }

    @Override
    public Connector create(String name, Map<String, String> config, Precondition condition) {
        String connector = required(name);
        Objects.requireNonNull(condition, "condition");
        Map<String, String> body = createConfig(connector, config);
        requireInstalled(body.get(CONNECTOR_CLASS));
        Optional<Current> now = currentOrAbsent(connector);
        requireMatch(
                condition, now.map(c -> c.etag(typed(c.plugin()))).orElseGet(() -> ConnectEtags.absent(connector)));
        Sensitivity sensitivity = typed(body.get(CONNECTOR_CLASS));
        Map<String, Object> request = new LinkedHashMap<>();
        request.put(NAME, connector);
        request.put("config", body);
        List<String> secrets = sensitivity.secrets(body);
        CappedHttp.Reply reply = send("POST", "/connectors", JSON.writeValueAsBytes(request), true, secrets);
        if (reply.status() == 409 && !exists(connector)) {
            // A conflict that is not the name being taken: a rebalance or a concurrent change. Nothing was applied.
            throw failure(
                    Status.UNAVAILABLE,
                    ErrorReasons.UNEXPECTED_SYSTEM,
                    Dispatch.REJECTED,
                    message(reply, secrets),
                    Map.of(REBALANCING, "true"));
        }
        ok(reply, true, secrets, true);
        return readBack(connector);
    }

    @Override
    public ConnectorPreview previewUpdate(String name, ConfigEdit edit) {
        Objects.requireNonNull(edit, "edit");
        Current current = current(required(name));
        Map<String, String> merged = merged(current, edit);
        Typing resolved = requireInstalled(current.plugin());
        Validation validation = validate(resolved.className(), withName(current.name(), merged));
        // The etag is the one connector(), update() and delete() compute, so it is taken with the same typing; the
        // masking also covers what the merged settings are typed as.
        Sensitivity typing = resolved.sensitivity();
        Sensitivity sensitivity = typing.and(validation.passwords());
        List<ConfigChange> changes = new ArrayList<>();
        Set<String> keys = new TreeSet<>(edit.set().keySet());
        keys.addAll(edit.remove());
        for (String key : keys) {
            changes.add(change(
                    sensitivity,
                    key,
                    current.raw().get(key),
                    merged.get(key),
                    edit.set().containsKey(key)));
        }
        long touched = changes.stream()
                .filter(c -> c.kind() != ConfigChange.Kind.UNCHANGED)
                .count();
        List<String> effects = touched == 0
                ? List.of("Changes nothing: the settings are as they are.")
                : List.of("Restarts the connector's " + current.tasks().size() + " tasks with the new settings.");
        return new ConnectorPreview(
                preview(changes, new Estimate(Count.exact(current.tasks().size()), "task"), current.etag(typing)),
                changes,
                validation.errors(),
                validation.errors().isEmpty(),
                current.tasks(),
                List.of(),
                effects);
    }

    @Override
    public Connector update(String name, ConfigEdit edit, Precondition condition) {
        Objects.requireNonNull(edit, "edit");
        Objects.requireNonNull(condition, "condition");
        Current current = current(required(name));
        requireInstalled(current.plugin());
        Sensitivity sensitivity = typed(current.plugin());
        requireMatch(condition, current.etag(sensitivity));
        Map<String, String> merged = merged(current, edit);
        List<String> secrets = sensitivity.secrets(merged);
        ok(
                send(
                        "PUT",
                        CONNECTORS + enc(current.name()) + "/config",
                        JSON.writeValueAsBytes(merged),
                        true,
                        secrets),
                true,
                secrets);
        return readBack(current.name());
    }

    @Override
    public ConnectorPreview previewDelete(String name) {
        Current current = current(required(name));
        Sensitivity sensitivity = typed(current.plugin());
        List<ConfigChange> changes = new ArrayList<>();
        new TreeMap<>(current.raw()).forEach((key, value) -> changes.add(change(sensitivity, key, value, null, false)));
        List<String> effects = List.of("Stops the connector and its "
                + current.tasks().size() + " tasks and removes its settings. Connect keeps the offsets it stored.");
        return new ConnectorPreview(
                preview(changes, new Estimate(Count.exact(current.tasks().size()), "task"), current.etag(sensitivity)),
                changes,
                List.of(),
                true,
                current.tasks(),
                List.of(),
                effects);
    }

    @Override
    public void delete(String name, Precondition condition) {
        Objects.requireNonNull(condition, "condition");
        Current current = current(required(name));
        Sensitivity sensitivity = typed(current.plugin());
        requireMatch(condition, current.etag(sensitivity));
        List<String> secrets = sensitivity.secrets(current.raw());
        ok(send("DELETE", CONNECTORS + enc(current.name()), null, true, secrets), true, secrets);
    }

    @Override
    public ConnectorPreview previewControl(String name, ConnectorControl control) {
        Objects.requireNonNull(control, "control");
        Current current = current(required(name));
        Sensitivity sensitivity = typed(current.plugin());
        List<ConnectorTask> reached =
                switch (control) {
                    case ConnectorControl.Restart restart ->
                        restart.includeTasks()
                                ? current.tasks().stream()
                                        .filter(task -> !restart.onlyFailed() || task.state() == ConnectorState.FAILED)
                                        .toList()
                                : List.of();
                    case ConnectorControl.Pause _, ConnectorControl.Resume _ -> current.tasks();
                };
        String effect =
                switch (control) {
                    case ConnectorControl.Pause _ ->
                        "Stops processing on " + current.name() + "'s "
                                + current.tasks().size() + " tasks; they keep their resources.";
                    case ConnectorControl.Resume _ ->
                        "Lets " + current.name() + "'s " + current.tasks().size() + " tasks process again.";
                    case ConnectorControl.Restart restart ->
                        "Restarts " + current.name()
                                + (restart.includeTasks()
                                        ? " and its " + reached.size() + (restart.onlyFailed() ? " failed" : "")
                                                + " tasks"
                                        : "")
                                + (restart.includeTasks() ? "" : (restart.onlyFailed() ? " if it has failed" : ""))
                                + ".";
                };
        return new ConnectorPreview(
                preview(List.of(), new Estimate(Count.exact(reached.size()), "task"), current.controlEtag(sensitivity)),
                List.of(),
                List.of(),
                true,
                reached,
                List.of(),
                List.of(effect));
    }

    @Override
    public Connector control(String name, ConnectorControl control, Precondition condition) {
        Objects.requireNonNull(control, "control");
        Objects.requireNonNull(condition, "condition");
        Current current = current(required(name));
        Sensitivity sensitivity = typed(current.plugin());
        requireMatch(condition, current.controlEtag(sensitivity));
        List<String> secrets = sensitivity.secrets(current.raw());
        String base = CONNECTORS + enc(current.name());
        CappedHttp.Reply reply =
                switch (control) {
                    case ConnectorControl.Pause _ -> send("PUT", base + "/pause", null, true, secrets);
                    case ConnectorControl.Resume _ -> send("PUT", base + "/resume", null, true, secrets);
                    case ConnectorControl.Restart restart ->
                        send(
                                "POST",
                                base + "/restart?includeTasks=" + restart.includeTasks() + "&onlyFailed="
                                        + restart.onlyFailed(),
                                null,
                                true,
                                secrets);
                };
        ok(reply, true, secrets);
        return readBack(current.name());
    }

    /**
     * The connector after an accepted write. Connect may not show it for a moment, so a miss is tried again briefly. A
     * failure after the write was accepted is never "not sent": the change is in, only the answer is missing.
     */
    private Connector readBack(String name) {
        long until = System.nanoTime() + READ_BACK.toNanos();
        BrokerException last;
        do {
            try {
                return connector(name);
            } catch (BrokerException e) {
                last = e;
            }
        } while (last.status() == Status.NOT_FOUND && System.nanoTime() < until && paused());
        throw new BrokerException(
                last.status(),
                last.info(),
                Dispatch.IN_DOUBT,
                null,
                "The change was accepted, but the connector could not be read back: " + last.getMessage());
    }

    /** Waits a moment before a read is tried again; false when the thread was interrupted, and nothing is tried again. */
    private static boolean paused() {
        try {
            Thread.sleep(PAUSE.toMillis());
            return true;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    // ---- state ----

    /** A connector as it is now, with its raw settings (never returned) and its tasks. */
    private record Current(
            String name,
            Map<String, String> raw,
            Optional<JsonNode> status,
            ConnectorType type,
            ConnectorState state,
            List<ConnectorTask> tasks) {

        String plugin() {
            return raw.getOrDefault(CONNECTOR_CLASS, "");
        }

        String etag(Sensitivity sensitivity) {
            return ConnectEtags.of(name, type, plugin(), raw, sensitivity, state);
        }

        String controlEtag(Sensitivity sensitivity) {
            return ConnectEtags.withTasks(name, type, plugin(), raw, sensitivity, state, tasks);
        }
    }

    private Current current(String name) {
        return currentOrAbsent(name).orElseThrow(() -> gone(name));
    }

    private Optional<Current> currentOrAbsent(String name) {
        CappedHttp.Reply config = send("GET", CONNECTORS + enc(name) + "/config", null, false);
        if (config.status() == 404) {
            return Optional.empty();
        }
        Map<String, String> raw = strings(json(ok(config, false, List.of())));
        Sensitivity sensitivity = typed(raw.getOrDefault(CONNECTOR_CLASS, ""));
        List<String> secrets = sensitivity.secrets(raw);
        CappedHttp.Reply status = send("GET", CONNECTORS + enc(name) + "/status", null, false);
        Optional<JsonNode> node =
                status.status() == 404 ? Optional.empty() : Optional.of(json(ok(status, false, secrets)));
        ConnectorState state = node.map(
                        n -> ConnectorState.of(n.path("connector").path("state").asString()))
                .orElse(ConnectorState.UNASSIGNED);
        ConnectorType type =
                node.map(n -> ConnectorType.of(n.path("type").asString())).orElse(ConnectorType.UNKNOWN);
        if (type == ConnectorType.UNKNOWN) {
            type = pluginType(raw.getOrDefault(CONNECTOR_CLASS, ""));
        }
        List<ConnectorTask> tasks =
                node.map(n -> tasks(n.path("tasks"), secrets)).orElse(List.of());
        return Optional.of(new Current(name, raw, node, type, state, tasks));
    }

    private boolean exists(String name) {
        CappedHttp.Reply reply = send("GET", CONNECTORS + enc(name) + "/config", null, false);
        if (reply.status() == 404) {
            return false;
        }
        ok(reply, false, List.of());
        return true;
    }

    private ConnectorType pluginType(String plugin) {
        try {
            List<ConnectorPlugin> all = plugins();
            String full = PluginNames.match(
                            plugin, all.stream().map(ConnectorPlugin::className).toList())
                    .orElse(plugin);
            return all.stream()
                    .filter(candidate -> candidate.className().equals(full))
                    .map(ConnectorPlugin::type)
                    .findFirst()
                    .orElse(ConnectorType.UNKNOWN);
        } catch (BrokerException _) {
            return ConnectorType.UNKNOWN;
        }
    }

    private Map<String, String> createConfig(String name, Map<String, String> config) {
        Objects.requireNonNull(config, "config");
        if (config.getOrDefault(CONNECTOR_CLASS, "").isBlank()) {
            throw refused(
                    Status.INVALID_ARGUMENT,
                    ErrorReasons.INVALID_ARGUMENT,
                    "A connector needs " + CONNECTOR_CLASS + ".");
        }
        if (config.containsKey(NAME) && !config.get(NAME).equals(name)) {
            throw refused(
                    Status.INVALID_ARGUMENT, ErrorReasons.INVALID_ARGUMENT, "The setting name must be " + name + ".");
        }
        return withName(name, config);
    }

    private static Map<String, String> withName(String name, Map<String, String> config) {
        Map<String, String> out = new TreeMap<>(config);
        out.put(NAME, name);
        return out;
    }

    private Map<String, String> merged(Current current, ConfigEdit edit) {
        Map<String, String> out = new TreeMap<>(current.raw());
        for (String key : edit.remove()) {
            if (key.equals(CONNECTOR_CLASS) || key.equals(NAME)) {
                throw refused(
                        Status.INVALID_ARGUMENT,
                        ErrorReasons.INVALID_ARGUMENT,
                        "The setting " + key + " cannot be removed.");
            }
            out.remove(key);
        }
        edit.set().forEach((key, value) -> {
            if (key.equals(NAME) && !value.equals(current.name())) {
                throw refused(Status.INVALID_ARGUMENT, ErrorReasons.INVALID_ARGUMENT, "A connector cannot be renamed.");
            }
            out.put(key, value);
        });
        return out;
    }

    /**
     * @param edited the caller sent {@code after} in an edit. A secret that is sent reads as changed whatever it is
     *     compared with: showing it as unchanged would tell a caller whether a guess is the current value.
     */
    private static ConfigChange change(
            Sensitivity sensitivity, String key, String before, String after, boolean edited) {
        ConfigChange.Kind kind;
        if (before == null && after == null) {
            kind = ConfigChange.Kind.UNCHANGED;
        } else if (before == null) {
            kind = ConfigChange.Kind.ADDED;
        } else if (after == null) {
            kind = ConfigChange.Kind.REMOVED;
        } else {
            boolean secret = edited && sensitivity.classify(key, after) instanceof ConfigValue.Masked;
            kind = !secret && before.equals(after) ? ConfigChange.Kind.UNCHANGED : ConfigChange.Kind.CHANGED;
        }
        return new ConfigChange(
                key,
                Optional.ofNullable(before).map(value -> sensitivity.classify(key, value)),
                Optional.ofNullable(after).map(value -> sensitivity.classify(key, value)),
                kind);
    }

    private static Preview preview(List<ConfigChange> changes, Estimate estimate, String etag) {
        List<AttributeChange> diff = new ArrayList<>();
        for (ConfigChange change : changes) {
            if (change.kind() != ConfigChange.Kind.UNCHANGED) {
                diff.add(new AttributeChange(
                        change.key(),
                        change.before().map(Object.class::cast),
                        change.after().map(Object.class::cast)));
            }
        }
        return new Preview(
                diff, Set.of(), estimate, etag, EtagBasis.CONFIGURATION, PreconditionEnforcement.CHECKED_BEFORE);
    }

    private static List<String> topicList(String raw) {
        if (raw == null || raw.isBlank()) {
            return List.of();
        }
        return Arrays.stream(raw.split(","))
                .map(String::trim)
                .filter(s -> !s.isEmpty())
                .sorted()
                .toList();
    }

    private void requireMatch(Precondition condition, String etag) {
        if (condition instanceof Precondition.IfMatch(var given) && !given.equals(etag)) {
            throw refused(
                    Status.FAILED_PRECONDITION,
                    ErrorReasons.PRECONDITION_FAILED,
                    "The connector changed since the preview.");
        }
        // None carries no etag, and a matching one runs the change, so neither needs a branch of its own.
    }

    // ---- typing and validation ----

    private record Validation(Set<String> passwords, List<ConfigError> errors) {}

    /** What a plugin class given as {@code connector.class} comes to: the class to ask, and what it types as secrets. */
    private record Typing(String className, Sensitivity sensitivity, boolean present) {}

    /** What the plugin types as a password. A plugin Connect definitely does not have is read with the conservative rule. */
    private Sensitivity typed(String plugin) {
        return resolve(plugin).sensitivity();
    }

    /**
     * Finds the plugin a connector's class names, the way Connect does: the full class, the simple name, or the simple
     * name without {@code Connector}, each only when exactly one installed class answers to it. When the plugin list does
     * not settle it (the name is not in the list, is ambiguous, or the list cannot be read) validation is asked with the
     * class as given, because Connect knows what it accepts. Nothing fails open: only a definite answer that no such
     * plugin exists, a 404 or a 400 naming the class, leaves the conservative rule, which masks whatever could be a
     * secret. Any other failure fails the read, with no value.
     */
    private Typing resolve(String plugin) {
        if (plugin.isEmpty()) {
            return new Typing(plugin, Sensitivity.conservative(), false);
        }
        Optional<Set<String>> listed = installedClasses();
        Optional<String> matched = listed.flatMap(classes -> PluginNames.match(plugin, classes));
        String ask = matched.orElse(plugin);
        Map<String, String> probe = new TreeMap<>();
        probe.put(CONNECTOR_CLASS, ask);
        probe.put(NAME, "openbroker-typing");
        try {
            return new Typing(ask, new Sensitivity(validate(ask, probe).passwords()), true);
        } catch (BrokerException e) {
            // Missing only when the list was readable and does not have the class, and Connect says it has none. A
            // class
            // the list has, or a list that could not be read, makes any failure a failure, whatever its status says.
            if (matched.isEmpty() && listed.isPresent() && noSuchPlugin(e, plugin)) {
                return new Typing(plugin, Sensitivity.conservative(), false);
            }
            throw e;
        }
    }

    /** Whether Connect said, definitely, that it has no such plugin. */
    private static boolean noSuchPlugin(BrokerException e, String plugin) {
        // A current worker wraps the lookup failure in a bad request and answers 500; others answer 400 or 404.
        return e.status() == Status.NOT_FOUND
                || (e.status() == Status.INVALID_ARGUMENT && e.getMessage().contains(plugin))
                || (e.getMessage().contains(NO_CLASS) && e.getMessage().contains(plugin));
    }

    /**
     * The classes the worker lists, kept for two seconds because one call asks several times, and read by one caller at a
     * time so concurrent calls make one request. A list that cannot be read is empty, which leaves validation to settle it and never makes a plugin missing.
     */
    private synchronized Optional<Set<String>> installedClasses() {
        long now = System.nanoTime();
        Installed known = installed.get();
        if (known == null || now - known.at() > INSTALLED_FOR.toNanos()) {
            try {
                known = new Installed(
                        plugins().stream().map(ConnectorPlugin::className).collect(Collectors.toSet()), now);
                installed.set(known);
            } catch (BrokerException _) {
                return Optional.empty();
            }
        }
        return Optional.of(known.classes());
    }

    /** Refuses a change to a plugin Connect definitely does not have, in words, before any value is sent. */
    private Typing requireInstalled(String plugin) {
        Typing typing = resolve(plugin);
        if (!typing.present()) {
            throw refused(
                    Status.INVALID_ARGUMENT,
                    ErrorReasons.INVALID_ARGUMENT,
                    "The Connect cluster has no plugin " + plugin + ".");
        }
        return typing;
    }

    private record Installed(Set<String> classes, long at) {}

    private Validation validate(String plugin, Map<String, String> config) {
        // Which of these values are secrets is what this call finds out, so none that is not plainly a plain setting
        // may appear in a failure: every value goes into the scrub list, except the class and the name.
        List<String> secrets = new ArrayList<>();
        config.forEach((key, value) -> {
            if (!key.equals(CONNECTOR_CLASS)
                    && !key.equals(NAME)
                    && !value.isEmpty()
                    && !Sensitivity.isReference(value)) {
                secrets.add(value);
            }
        });
        // Connect compares the class in the body with the one in the path as strings, so an alias is sent as the class.
        Map<String, String> sent = new TreeMap<>(config);
        sent.put(CONNECTOR_CLASS, plugin);
        CappedHttp.Reply reply = send(
                "PUT",
                "/connector-plugins/" + enc(plugin) + "/config/validate",
                JSON.writeValueAsBytes(sent),
                false,
                secrets);
        JsonNode body = json(ok(reply, false, secrets));
        Set<String> passwords = new HashSet<>();
        for (JsonNode item : body.path("configs")) {
            if ("PASSWORD".equals(item.path("definition").path("type").asString())) {
                passwords.add(item.path("definition").path(NAME).asString());
            }
        }
        List<String> hidden = new Sensitivity(passwords).secrets(config);
        List<ConfigError> errors = new ArrayList<>();
        for (JsonNode item : body.path("configs")) {
            String key = item.path("definition").path(NAME).asString();
            for (JsonNode error : item.path("value").path("errors")) {
                errors.add(new ConfigError(key, redactor().apply(Sensitivity.scrub(error.asString(), hidden))));
            }
        }
        return new Validation(passwords, errors);
    }

    // ---- HTTP ----

    private CappedHttp.Reply send(String method, String path, byte[] body, boolean write) {
        return send(method, path, body, write, List.of());
    }

    private CappedHttp.Reply send(String method, String path, byte[] body, boolean write, List<String> secrets) {
        return send(method, path, body, write, CappedHttp.REQUEST, secrets);
    }

    /**
     * Sends one request. Every change to a connector makes the workers share the work out again, and until they have,
     * Connect refuses to read what it holds. That passes in a moment, so a read waits for it for a few seconds. A
     * write is never sent twice: its failure says that the cluster is rebalancing, and the caller decides.
     */
    private CappedHttp.Reply send(
            String method, String path, byte[] body, boolean write, Duration limit, List<String> secrets) {
        long until = System.nanoTime() + Math.min(limit.toNanos(), REBALANCE.toNanos());
        CappedHttp.Reply reply = sendOnce(method, path, body, write, limit, secrets);
        while (!write && rebalancing(reply) && until - System.nanoTime() > PAUSE.toNanos() && paused()) {
            Duration left = Duration.ofNanos(Math.max(1, until - System.nanoTime()));
            reply = sendOnce(method, path, body, false, left, secrets);
        }
        return reply;
    }

    /** Whether Connect refused a request because its workers are sharing the work out again. */
    private boolean rebalancing(CappedHttp.Reply reply) {
        return (reply.status() == 409 || reply.status() == 500)
                && message(reply, List.of()).toLowerCase(Locale.ROOT).contains("rebalance");
    }

    private CappedHttp.Reply sendOnce(
            String method, String path, byte[] body, boolean write, Duration limit, List<String> secrets) {
        Redactor redactor = redactor();
        try {
            CappedHttp.Reply reply = http.exchange(TARGET, method, uri(path), body, redactor, write, timeout(limit));
            if (reply.status() >= 500) {
                CappedHttp.logFailure(TARGET, redactor, reply.status() + " " + message(reply, secrets));
            }
            return reply;
        } catch (BrokerException e) {
            CappedHttp.logFailure(TARGET, redactor, Sensitivity.scrub(e.getMessage(), secrets));
            throw e;
        }
    }

    /** {@code reply} when it is a success; the failure it stands for otherwise. */
    private CappedHttp.Reply ok(CappedHttp.Reply reply, boolean write, List<String> secrets) {
        return ok(reply, write, secrets, false);
    }

    private CappedHttp.Reply ok(CappedHttp.Reply reply, boolean write, List<String> secrets, boolean creating) {
        int status = reply.status();
        if (status >= 200 && status < 300) {
            return reply;
        }
        String said = message(reply, secrets);
        if (status >= 300 && status < 400) {
            throw refused(
                    Status.FAILED_PRECONDITION,
                    ErrorReasons.ENDPOINT_NOT_FOUND,
                    "The Connect cluster redirected the request. This client does not follow redirects.");
        }
        switch (status) {
            case 401 ->
                throw failure(
                        Status.UNAUTHENTICATED,
                        ErrorReasons.CREDENTIALS_REJECTED,
                        Dispatch.REJECTED,
                        "The Connect cluster refused the credentials.",
                        Map.of());
            case 403 ->
                throw failure(
                        Status.PERMISSION_DENIED,
                        ErrorReasons.NOT_AUTHORIZED,
                        Dispatch.REJECTED,
                        "The Connect cluster does not allow this account to do that: " + said,
                        Map.of());
            case 404 -> throw failure(Status.NOT_FOUND, ErrorReasons.RESOURCE_GONE, Dispatch.REJECTED, said, Map.of());
            case 409 -> {
                if (creating) {
                    throw failure(
                            Status.ALREADY_EXISTS, ErrorReasons.RESOURCE_EXISTS, Dispatch.REJECTED, said, Map.of());
                }
                // A rebalance or a concurrent change: nothing was applied, and asking again may work.
                throw failure(
                        Status.UNAVAILABLE,
                        ErrorReasons.UNEXPECTED_SYSTEM,
                        Dispatch.REJECTED,
                        said,
                        Map.of(REBALANCING, "true"));
            }
            case 400, 422 ->
                throw failure(
                        Status.INVALID_ARGUMENT, ErrorReasons.INVALID_ARGUMENT, Dispatch.REJECTED, said, Map.of());
            default ->
                throw failure(
                        Status.UNAVAILABLE,
                        ErrorReasons.UNEXPECTED_SYSTEM,
                        write ? Dispatch.IN_DOUBT : Dispatch.REJECTED,
                        "The Connect cluster answered " + status + ": " + said,
                        rebalancing(reply) ? Map.of(REBALANCING, "true") : Map.of());
        }
    }

    private String message(CappedHttp.Reply reply, List<String> secrets) {
        String said;
        try {
            said = json(reply).path("message").asString();
        } catch (BrokerException _) {
            said = "";
        }
        if (said.isEmpty()) {
            said = "the Connect cluster answered " + reply.status();
        }
        return redactor().apply(Sensitivity.scrub(said, secrets));
    }

    private JsonNode json(CappedHttp.Reply reply) {
        try {
            return JSON.readTree(reply.body());
        } catch (JacksonException _) {
            throw failure(
                    Status.INTERNAL,
                    ErrorReasons.BAD_RESPONSE,
                    Dispatch.REJECTED,
                    "The Connect cluster's answer was not JSON.",
                    Map.of());
        }
    }

    private static Map<String, String> strings(JsonNode object) {
        Map<String, String> out = new TreeMap<>();
        for (Map.Entry<String, JsonNode> entry : object.properties()) {
            out.put(
                    entry.getKey(),
                    entry.getValue().isNull() ? "" : entry.getValue().asString());
        }
        return out;
    }

    private URI uri(String path) {
        try {
            return URI.create(url() + path);
        } catch (IllegalArgumentException _) {
            throw refused(Status.INVALID_ARGUMENT, ErrorReasons.INVALID_ARGUMENT, "connect.url is not a URL.");
        }
    }

    private String url() {
        String raw =
                rawUrl().orElseThrow(() -> refused(Status.INVALID_ARGUMENT, ErrorReasons.INVALID_ARGUMENT, NOT_SET));
        URI uri;
        try {
            uri = URI.create(raw);
        } catch (IllegalArgumentException _) {
            throw refused(Status.INVALID_ARGUMENT, ErrorReasons.INVALID_ARGUMENT, "connect.url is not a URL.");
        }
        if (uri.getUserInfo() != null) {
            throw refused(
                    Status.INVALID_ARGUMENT,
                    ErrorReasons.INVALID_ARGUMENT,
                    "connect.url must not carry credentials; use connect.credentials.");
        }
        String scheme = uri.getScheme();
        if (scheme == null || (!scheme.equals("http") && !scheme.equals("https"))) {
            throw refused(Status.INVALID_ARGUMENT, ErrorReasons.INVALID_ARGUMENT, "connect.url must be http or https.");
        }
        return raw.endsWith("/") ? raw.substring(0, raw.length() - 1) : raw;
    }

    private Optional<String> rawUrl() {
        String raw = cluster.option(KafkaOptions.CONNECT_URL, "").trim();
        return raw.isEmpty() ? Optional.empty() : Optional.of(raw);
    }

    private Redactor redactor() {
        String raw = cluster.option(KafkaOptions.CONNECT_CREDENTIALS, "");
        if (raw.isEmpty()) {
            return Redactor.none();
        }
        int colon = raw.indexOf(':');
        if (colon < 0) {
            throw new BrokerException(
                    Status.INVALID_ARGUMENT,
                    ErrorInfo.of(ErrorReasons.INVALID_ARGUMENT),
                    Dispatch.NOT_SENT,
                    null,
                    "connect.credentials must be user:password.");
        }
        return Redactor.of(raw.substring(0, colon), raw.substring(colon + 1));
    }

    private Duration timeout(Duration limit) {
        Duration timeout = limit;
        Optional<Deadline> deadline = CallScope.deadline();
        if (deadline.isPresent()) {
            Duration left = deadline.get().remaining(cluster.options().clock());
            if (left.compareTo(timeout) < 0) {
                timeout = left;
            }
        }
        if (timeout.isZero() || timeout.isNegative()) {
            throw refused(Status.DEADLINE_EXCEEDED, "DEADLINE_EXCEEDED", "The call's deadline passed");
        }
        return timeout;
    }

    private BrokerException refused(Status status, String reason, String message) {
        return CappedHttp.failed(status, reason, Dispatch.NOT_SENT, redactor(), message);
    }

    private BrokerException failure(
            Status status, String reason, Dispatch dispatch, String message, Map<String, String> metadata) {
        return new BrokerException(
                status,
                ErrorInfo.of(reason, metadata),
                dispatch,
                null,
                redactor().apply(message));
    }

    private BrokerException gone(String name) {
        return failure(
                Status.NOT_FOUND,
                ErrorReasons.RESOURCE_GONE,
                Dispatch.NOT_SENT,
                "The connector " + name + " does not exist.",
                Map.of());
    }

    private String required(String name) {
        if (name == null || name.isBlank()) {
            throw refused(Status.INVALID_ARGUMENT, ErrorReasons.INVALID_ARGUMENT, "A connector name is required.");
        }
        return name;
    }

    private static String enc(String name) {
        return URLEncoder.encode(name, StandardCharsets.UTF_8).replace("+", "%20");
    }
}
