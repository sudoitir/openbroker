package io.github.sudoitir.openbroker.rabbitmq.messaging;

import io.github.sudoitir.openbroker.BrokerException;
import io.github.sudoitir.openbroker.Deadline;
import io.github.sudoitir.openbroker.Status;
import io.github.sudoitir.openbroker.model.ResourceId;
import io.github.sudoitir.openbroker.rabbitmq.admin.ManagementClient;
import io.github.sudoitir.openbroker.rabbitmq.admin.RabbitMqCluster;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.TreeSet;
import java.util.regex.Pattern;
import java.util.regex.PatternSyntaxException;
import java.util.stream.Stream;
import tools.jackson.databind.JsonNode;

/**
 * What is set on a queue now: its flags, its arguments and the policies on it, read from the broker's configuration.
 * The policy that the management API shows with a queue's statistics is a sample, and can be from before a change.
 *
 * <p>Where an argument, a policy and an operator policy set the same thing, the queue type and the release decide which
 * one wins. This keeps every value, and each question takes the one that is worst for the messages.
 */
final class QueueSettings {

    /** From 4.0, what a quorum queue has where nothing is set. */
    private static final long DEFAULT_DELIVERY_LIMIT = 20;

    private static final String DELIVERY_LIMIT = "delivery-limit";
    private static final String EFFECTIVE = "effective_policy_definition";
    private static final String QUORUM = "quorum";
    private static final String CLASSIC = "classic";
    private static final String ARGUMENT = "x-";
    /** The one overflow mode that refuses a message without a side effect. Any other counts as dropping the oldest. */
    private static final String REFUSES = "reject-publish";

    /**
     * Every argument (after its {@code x-}) and policy key that RabbitMQ 3.13 to 4.4 knows for a classic or quorum queue;
     * ADR-0056 says what each means for a move. A key that is not here may do anything to the messages.
     */
    private static final Set<String> KNOWN = Set.of(
            "alternate-exchange",
            "consumer-disconnected-timeout",
            "consumer-timeout",
            "dead-letter-exchange",
            "dead-letter-routing-key",
            "dead-letter-strategy",
            "delayed-retry-max",
            "delayed-retry-min",
            "delayed-retry-type",
            DELIVERY_LIMIT,
            "expires",
            "federation-upstream",
            "federation-upstream-pattern",
            "federation-upstream-set",
            "ha-mode",
            "ha-params",
            "ha-promote-on-failure",
            "ha-promote-on-shutdown",
            "ha-sync-batch-size",
            "ha-sync-mode",
            "max-in-memory-bytes",
            "max-in-memory-length",
            "max-length",
            "max-length-bytes",
            "max-priority",
            "member-placement-tag",
            "message-ttl",
            "overflow",
            "queue-leader-locator",
            "queue-master-locator",
            "queue-mode",
            "queue-type",
            "queue-version",
            "quorum-initial-group-size",
            "routing-key",
            "shards-per-node",
            "single-active-consumer",
            "stream-filter-size-bytes",
            "target-group-size");

    /** A policy with one of these does not apply to a queue of the type, whatever else is in it. */
    private static final Map<String, Set<String>> NOT_FOR = Map.of(
            QUORUM,
            Set.of("ha-mode", "ha-params", "ha-sync-mode", "queue-master-locator"),
            CLASSIC,
            Set.of(DELIVERY_LIMIT, "max-in-memory-length", "max-in-memory-bytes", "target-group-size"));

    /**
     * The regular expressions that mean the same to Java and to the broker: literal text, dots, anchors, simple
     * classes, groups, alternatives and repetition.
     */
    private static final Pattern SHARED_SYNTAX = Pattern.compile(
            "(?:[A-Za-z0-9 _/:;,@#%&=~!'\"<>-]|\\\\[.\\-_/:|+*?()\\[\\]{}^$\\\\dDwWsSbB]|[.^$|)]|\\((?:\\?(?:[:=!]|i\\))|(?!\\?))"
                    + "|\\[\\^?(?:[A-Za-z0-9 _/:.,@#%=~!+*?$()|-]|\\\\[.\\-dws])+\\]|[*+?]|\\{\\d+(?:,\\d*)?})*+");

    private static final Pattern PRINTABLE = Pattern.compile("[ -~]*");

    private final JsonNode queue;
    private final List<JsonNode> policies;
    private final Optional<String> unknown;

    private QueueSettings(JsonNode queue, List<JsonNode> policies, Optional<String> unknown) {
        this.queue = queue;
        this.policies = policies;
        this.unknown = unknown;
    }

    /** Reads the settings of {@code id}. Fails {@code NOT_FOUND} when there is no such queue. */
    static QueueSettings read(RabbitMqCluster cluster, ResourceId id, Deadline deadline, String operation) {
        String vhost = id.path().segments().getFirst();
        String path = RabbitMqMessages.queuePath(vhost, id.name());
        ManagementClient management = cluster.management();
        JsonNode queue = management
                .get(path, Map.of("disable_stats", "true", "enable_queue_totals", "true"), deadline, operation)
                .body();
        JsonNode effective = queue.path(EFFECTIVE);
        if (effective.isMissingNode()) {
            // From 4.2 the broker says what is in effect, for a classic queue only in this shorter answer.
            effective = management
                    .get(path, Map.of("disable_stats", "true"), deadline, operation)
                    .body()
                    .path(EFFECTIVE);
        }
        if (!effective.isMissingNode()) {
            return new QueueSettings(queue, List.of(effective), Optional.empty());
        }
        // Earlier releases name only the policy, and nothing says which operator policy applies.
        List<JsonNode> policies = new ArrayList<>();
        try {
            JsonNode name = queue.path("policy");
            // The answer leaves out the name when there is no policy. One without counts says nothing of the queue.
            if (!name.isString() && !queue.path("messages_ready").isNumber()) {
                return unknown(queue, "The broker does not say which policy applies to the queue.");
            }
            if (!name.asString("").isEmpty()) {
                policies.add(management
                        .get(
                                "/api/policies/" + RabbitMqMessages.segment(vhost) + "/"
                                        + RabbitMqMessages.segment(name.asString()),
                                Map.of(),
                                deadline,
                                operation)
                        .body()
                        .path("definition"));
            }
            JsonNode all = management
                    .get("/api/operator-policies/" + RabbitMqMessages.segment(vhost), Map.of(), deadline, operation)
                    .body();
            Matching matching = matching(all, id.name(), queue.path("type").asString(""));
            if (matching.unclear().isPresent()) {
                return unknown(queue, matching.unclear().get());
            }
            matching.definition().ifPresent(policies::add);
        } catch (BrokerException e) {
            if (e.status() == Status.PERMISSION_DENIED || e.status() == Status.UNAUTHENTICATED) {
                return unknown(queue, "This account may not read the policies of the virtual host.");
            }
            if (e.status() == Status.NOT_FOUND) {
                return unknown(queue, "The policy of the queue changed while it was read.");
            }
            throw e;
        }
        return new QueueSettings(queue, List.copyOf(policies), Optional.empty());
    }

    private static QueueSettings unknown(JsonNode queue, String why) {
        return new QueueSettings(queue, List.of(), Optional.of(why));
    }

    /** The definition of the operator policy on a queue, or why it cannot be told. */
    record Matching(Optional<JsonNode> definition, Optional<String> unclear) {}

    /**
     * The policy of {@code all} that the broker puts on the queue: of those for its type that match its name, the one
     * with the highest priority. Unclear when two have that priority, or when Java may read a pattern differently.
     */
    static Matching matching(JsonNode all, String name, String type) {
        List<JsonNode> matches = new ArrayList<>();
        long highest = Long.MIN_VALUE;
        for (JsonNode policy : all) {
            JsonNode definition = policy.path("definition");
            String to = policy.path("apply-to").asString("");
            if (!Set.of("all", "queues", type + "_queues").contains(to)
                    || NOT_FOR.getOrDefault(type, Set.of()).stream().anyMatch(definition::has)) {
                continue;
            }
            Optional<Boolean> match = matches(policy.path("pattern").asString(""), name);
            if (match.isEmpty()) {
                return new Matching(
                        Optional.empty(),
                        Optional.of("It cannot be told whether the operator policy "
                                + policy.path("name").asString("") + " applies to the queue."));
            }
            long priority = policy.path("priority").asLong(0);
            if (match.get() && priority >= highest) {
                if (priority > highest) {
                    matches.clear();
                }
                highest = priority;
                matches.add(definition);
            }
        }
        if (matches.stream().distinct().count() > 1) {
            return new Matching(
                    Optional.empty(), Optional.of("Two operator policies of the same priority match the queue."));
        }
        return new Matching(matches.stream().findFirst(), Optional.empty());
    }

    private static Optional<Boolean> matches(String pattern, String name) {
        if (!PRINTABLE.matcher(name).matches()
                || !SHARED_SYNTAX.matcher(pattern).matches()) {
            return Optional.empty();
        }
        try {
            return Optional.of(Pattern.compile(pattern).matcher(name).find());
        } catch (PatternSyntaxException _) {
            return Optional.empty();
        }
    }

    /** Why the settings are not known, when they are not. */
    Optional<String> unknown() {
        return unknown;
    }

    /** {@code classic} or {@code quorum}, or empty text when the broker does not say. */
    String type() {
        return queue.path("type").asString("");
    }

    boolean quorum() {
        return QUORUM.equals(type());
    }

    boolean flag(String name) {
        return queue.path(name).asBoolean(false);
    }

    /** What consumers hold now, which only a classic queue says; a quorum queue's number is a sample. */
    OptionalLong unacknowledged() {
        JsonNode number = queue.path("messages_unacknowledged");
        return CLASSIC.equals(type()) && number.isNumber() ? OptionalLong.of(number.asLong()) : OptionalLong.empty();
    }

    /** Whether the last sample, which is a few seconds old, had nothing in the queue. */
    boolean sampledEmpty() {
        return queue.path("messages_ready").asLong(0) == 0
                && queue.path("messages_unacknowledged").asLong(0) == 0;
    }

    /** The settings that no release is known to have, in order. An argument without {@code x-} is never the broker's. */
    List<String> unfamiliar() {
        Set<String> out = new TreeSet<>();
        queue.path("arguments").propertyNames().stream()
                .filter(name -> name.startsWith(ARGUMENT) && !KNOWN.contains(name.substring(ARGUMENT.length())))
                .forEach(out::add);
        policies.stream()
                .flatMap(policy -> policy.propertyNames().stream())
                .filter(name -> !KNOWN.contains(name))
                .forEach(out::add);
        return List.copyOf(out);
    }

    /** Every value of {@code key}, from the argument and the policies. */
    List<JsonNode> values(String key) {
        return Stream.concat(
                        Stream.of(queue.path("arguments").path(ARGUMENT + key)),
                        policies.stream().map(policy -> policy.path(key)))
                .filter(value -> !value.isMissingNode() && !value.isNull())
                .toList();
    }

    boolean has(String key) {
        return !values(key).isEmpty();
    }

    /** The smallest value of a limit. */
    OptionalLong smallest(String key) {
        return numbers(key).stream()
                .mapToLong(Long::longValue)
                .filter(value -> value >= 0)
                .min();
    }

    private List<Long> numbers(String key) {
        return values(key).stream()
                .filter(JsonNode::isNumber)
                .map(JsonNode::asLong)
                .toList();
    }

    /** Whether the queue may drop its oldest message when it is full, which no confirm reports. */
    boolean dropsOldest() {
        List<JsonNode> modes = values("overflow");
        return modes.isEmpty() || !modes.stream().allMatch(mode -> REFUSES.equals(mode.asString("")));
    }

    /**
     * How often a quorum queue delivers a message before it drops or dead-letters it, or empty when it has no limit.
     * Before 4.0 the lowest value wins, and a negative one is not "none": the queue drops a message the first time it
     * comes back, so it is 0 here. From 4.0 a negative value yields to any other, and is "none" only alone.
     */
    OptionalLong deliveryLimit(RabbitMqCluster cluster) {
        boolean four = cluster.atLeast(4, 0);
        List<Long> set = numbers(DELIVERY_LIMIT);
        if (set.isEmpty()) {
            return four ? OptionalLong.of(DEFAULT_DELIVERY_LIMIT) : OptionalLong.empty();
        }
        return four ? smallest(DELIVERY_LIMIT) : OptionalLong.of(Math.max(0, Collections.min(set)));
    }
}
