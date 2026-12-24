package io.github.sudoitir.openbroker.artemis.internal;

import io.github.sudoitir.openbroker.BrokerException;
import io.github.sudoitir.openbroker.Deadline;
import io.github.sudoitir.openbroker.ErrorReasons;
import io.github.sudoitir.openbroker.artemis.JolokiaRequest;
import io.github.sudoitir.openbroker.messaging.BulkEnd;
import io.github.sudoitir.openbroker.messaging.BulkNotice;
import io.github.sudoitir.openbroker.messaging.BulkOutcome;
import io.github.sudoitir.openbroker.messaging.Count;
import io.github.sudoitir.openbroker.messaging.MessageRef;
import io.github.sudoitir.openbroker.model.ResourceId;
import io.github.sudoitir.openbroker.model.Shard;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;
import java.util.function.LongSupplier;
import java.util.stream.Collectors;
import org.jspecify.annotations.Nullable;
import tools.jackson.databind.JsonNode;

/**
 * A retry, which sends each message to its original address and there to the queue it came from (ADR-0059). The broker
 * loses a message whose queue is unsafe or on another address by now, and counts one that it leaves where it is, because
 * its queue is gone, as retried. So the messages are told apart by their origin before any is taken.
 */
final class Retry {

    static final String ORIGINAL_ADDRESS = "_AMQ_ORIG_ADDRESS";

    private static final String ORIGINAL_QUEUE = "_AMQ_ORIG_QUEUE";

    private static final String UNKNOWN = ORIGINAL_QUEUE + " IS NULL OR " + ORIGINAL_ADDRESS + " IS NULL";

    /** The group of the messages that carry no original queue. */
    private static final String NONE = "null";

    /** How many of the messages that stay are named. */
    private static final int NAMED = 1_000;

    private static final String CHOOSE =
            " Nothing was retried. Messages that came from other queues can be retried when they are chosen by id.";

    private final NodeHandle node;
    private final ResourceId source;
    private final String mbean;
    private final TargetCheck targets;
    private final Cluster cluster;

    /** The queues that keep what is sent to them, each with the filter of the messages that would reach it. */
    private final Map<String, String> safe = new LinkedHashMap<>();
    /** The queues that messages came from and that are gone. */
    private final List<String> gone = new ArrayList<>();
    /** Whether some messages do not say where they came from. */
    private boolean unknownOrigin;
    /** What stands against the first queue that can lose messages. */
    private @Nullable BulkNotice unsafe;

    /**
     * Fails {@code FAILED_PRECONDITION} when it cannot be told where the messages came from.
     *
     * @param selector the messages to look at, or empty for every message
     */
    Retry(Cluster cluster, NodeHandle node, Deadline deadline, ResourceId source, String mbean, String selector) {
        this.node = node;
        this.source = source;
        this.mbean = mbean;
        this.targets = new TargetCheck(cluster, node, deadline);
        this.cluster = cluster;
        findOrigins(selector);
    }

    /** Retries chosen messages: refused when one came from an unsafe queue, or when that cannot be told of one. */
    BulkOutcome chosen(List<Long> ids, Function<List<Long>, BulkOutcome> byIds) {
        BulkNotice against = unsafe;
        if (against == null && staying().isEmpty()) {
            return byIds.apply(ids);
        }
        Set<Long> stay = staying().isEmpty() ? Set.of() : targets.among(mbean, source, staying(), ids);
        List<Long> rest = ids.stream().filter(id -> !stay.contains(id)).toList();
        if (against != null && !rest.isEmpty()) {
            Set<Long> known = safe.isEmpty() ? Set.of() : targets.among(mbean, source, going(), rest);
            if (!known.containsAll(rest)) {
                targets.require(List.of(TargetCheck.refuses(
                        against.code(),
                        "At least one of the chosen messages is not known to have come from a queue that keeps it. "
                                + against.text())));
            }
        }
        BulkOutcome done = rest.isEmpty() ? BulkOutcome.accounted(0, List.of(), "", false) : byIds.apply(rest);
        return with(done, Count.exact(stay.size()), stay.stream().sorted().toList());
    }

    /**
     * Retries everything that the selector matches. The broker's own operation for all messages counts those that it left in
     * place, and loses sight of a scheduled one among them, so it is used only when none stays. Otherwise the messages
     * are retried by id; up to 2.44 at least there is no operation with a filter.
     *
     * @param retryMessages the broker's operation for all messages
     * @param list the ids of the messages that match a filter
     */
    BulkOutcome matching(
            String selector,
            LongSupplier retryMessages,
            Function<String, List<Long>> list,
            Function<List<Long>, BulkOutcome> byIds) {
        if (unsafe != null) {
            targets.require(List.of(TargetCheck.refuses(unsafe.code(), unsafe.text() + CHOOSE)));
        }
        if (staying().isEmpty()) {
            return selector.isEmpty()
                    ? BulkOutcome.accounted(retryMessages.getAsLong(), List.of(), "", false)
                    : byIds.apply(list.apply(selector));
        }
        String stay = and(selector, staying());
        List<Long> named = targets.ids(mbean, source, stay, NAMED);
        Count staying = named.size() < NAMED ? Count.exact(named.size()) : targets.count(mbean, source, stay);
        List<Long> ids = safe.isEmpty() ? List.of() : list.apply(and(selector, going()));
        return with(byIds.apply(ids), staying, named);
    }

    /** The outcome of the others, with the messages that stay. */
    private BulkOutcome with(BulkOutcome others, Count staying, List<Long> named) {
        if (named.isEmpty()) {
            return others;
        }
        List<MessageRef> notDone = named.stream()
                .map(id -> new MessageRef(source, Shard.node(node.id()), String.valueOf(id)))
                .collect(Collectors.toCollection(ArrayList::new));
        notDone.addAll(others.notDone());
        String reason = (named.size() < NAMED ? named.size() : "At least " + NAMED)
                + " of the messages stay in the queue: " + why()
                + (named.size() < NAMED ? "" : " The first " + NAMED + " of them are named.")
                + (others.notDoneReason().isEmpty() ? "" : " " + others.notDoneReason());
        return new BulkOutcome(
                others.done(),
                notDone,
                reason,
                others.end() == BulkEnd.COMPLETE ? BulkEnd.PARTIAL : others.end(),
                ArtemisMessages.sum(others.left(), staying),
                others.unknown(),
                others.mayRepeat());
    }

    private String why() {
        return gone.isEmpty()
                ? "some messages do not say which queue they came from."
                : "some messages came from a queue that is gone (" + String.join(", ", gone)
                        + "), or do not say which one.";
    }

    // ---- where the messages came from -----------------------------------------

    /**
     * The broker groups the messages by their queue in one request, but up to 2.44 at least it looks at the first 200
     * only, and up to 2.33 at least it does not name the queue of one that came over AMQP. A browse with a filter sees
     * every message, so the first one of an origin that is not known yet is asked for until there is none.
     */
    private void findOrigins(String selector) {
        JsonNode groups = targets.single(
                        JolokiaRequest.exec(
                                mbean, "countMessages(java.lang.String,java.lang.String)", selector, ORIGINAL_QUEUE),
                        source)
                .valueParsed(cluster.mapper());
        Set<String> names = new LinkedHashSet<>();
        if (groups != null && groups.isObject()) {
            groups.propertyNames().stream().filter(name -> !name.equals(NONE)).forEach(names::add);
        }
        names.forEach(this::add);
        while (true) {
            JsonNode message = first(and(selector, unexplained(names)));
            if (message == null) {
                return;
            }
            Optional<String> queue = property(message, ORIGINAL_QUEUE);
            Optional<String> address = property(message, ORIGINAL_ADDRESS);
            if ((queue.isEmpty() || address.isEmpty()) && !unknownOrigin) {
                unknownOrigin = true;
            } else if (queue.isPresent() && names.add(queue.get())) {
                add(queue.get());
            } else if (queue.isPresent() && address.isPresent() && unsafe == null) {
                unsafe = TargetCheck.refuses(
                        ErrorReasons.PRECONDITION_FAILED,
                        "The queue " + queue.get()
                                + " that messages came from is on another address by now. The broker sends"
                                + " them to their original address, " + address.get() + ", and would lose them.");
            } else {
                targets.require(List.of(TargetCheck.refuses(
                        ErrorReasons.PRECONDITION_FAILED,
                        "The broker does not say which queue some of the messages came from, so it cannot be told"
                                + " whether that one can lose them.")));
            }
        }
    }

    /** The messages that nothing is known about yet, by the origins that are known. */
    private String unexplained(Set<String> names) {
        List<String> parts = new ArrayList<>();
        if (!unknownOrigin) {
            parts.add(UNKNOWN);
        }
        parts.add(
                names.isEmpty()
                        ? ORIGINAL_QUEUE + " IS NOT NULL"
                        : names.stream()
                                .map(name -> ORIGINAL_QUEUE + " <> " + quoted(name))
                                .collect(Collectors.joining(" AND ", "(", ")")));
        if (unsafe == null) {
            safe.forEach((name, reaches) ->
                    parts.add("(" + ORIGINAL_QUEUE + " = " + quoted(name) + " AND NOT " + reaches + ")"));
        }
        return String.join(" OR ", parts);
    }

    private void add(String name) {
        TargetCheck.Target target;
        try {
            target = targets.target(name);
        } catch (BrokerException e) {
            if (ErrorReasons.RESOURCE_GONE.equals(e.reason())) {
                gone.add(name);
                return;
            }
            throw e;
        }
        Optional<BulkNotice> against = against(target);
        if (against.isPresent()) {
            unsafe = unsafe == null ? against.get() : unsafe;
            return;
        }
        // The messages of a wildcard address have the addresses they were sent to, and each of those reaches it.
        safe.put(
                name,
                TargetCheck.wildcard(target.address())
                        ? "(" + ORIGINAL_ADDRESS + " IS NOT NULL)"
                        : "(" + ORIGINAL_ADDRESS + " = " + quoted(target.address()) + " OR " + ORIGINAL_ADDRESS + " = "
                                + quoted(target.address() + "::" + name) + ")");
    }

    /** The messages that a retry brings back, as a filter. */
    private String going() {
        return safe.entrySet().stream()
                .map(e -> "(" + ORIGINAL_QUEUE + " = " + quoted(e.getKey()) + " AND " + e.getValue() + ")")
                .collect(Collectors.joining(" OR "));
    }

    /** The messages that the broker leaves where they are, as a filter, or empty when there are none. */
    private String staying() {
        List<String> parts = new ArrayList<>();
        if (unknownOrigin) {
            parts.add(UNKNOWN);
        }
        gone.forEach(name -> parts.add(ORIGINAL_QUEUE + " = " + quoted(name)));
        return String.join(" OR ", parts);
    }

    private Optional<BulkNotice> against(TargetCheck.Target target) {
        String queue = "The queue " + target.name() + " that messages came from";
        Optional<BulkNotice> refusal =
                target.notices().stream().filter(BulkNotice::refuses).findFirst();
        if (refusal.isPresent()) {
            return Optional.of(TargetCheck.refuses(
                    refusal.get().code(),
                    queue + " can lose them. " + refusal.get().text()));
        }
        return targets.exclusiveDivert(target.address())
                .map(divert ->
                        TargetCheck.diverted(queue + " is on the address " + target.address() + ", which", divert));
    }

    /** The properties of the first message that matches, or null. */
    private @Nullable JsonNode first(String selector) {
        JsonNode rows = targets.single(
                        JolokiaRequest.exec(mbean, "browse(int,int,java.lang.String)", 1, 1, selector), source)
                .valueParsed(cluster.mapper());
        return rows == null || rows.isEmpty() ? null : rows.get(0).path("StringProperties");
    }

    /** An AMQP message has the property under a prefix that says which of its parts it is from. */
    private static Optional<String> property(JsonNode properties, String property) {
        for (String name : properties.propertyNames()) {
            if (name.equals(property) || name.endsWith("." + property)) {
                return Optional.of(properties.path(name).asString());
            }
        }
        return Optional.empty();
    }

    /** Both filters, of which the first may be empty. */
    static String and(String selector, String filter) {
        return selector.isEmpty() ? filter : "(" + selector + ") AND (" + filter + ")";
    }

    static String quoted(String value) {
        return "'" + value.replace("'", "''") + "'";
    }
}
