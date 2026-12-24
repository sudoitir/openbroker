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
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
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
    private final Origins origins;

    /** The messages of the queue by where they came from, each as a filter, or empty when there are none of the kind. */
    private record Origins(
            String safe,
            String staying,
            List<String> gone,
            @Nullable BulkNotice unsafe) {}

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
        this.origins = origins(cluster, selector);
    }

    /** Retries chosen messages: refused when one came from an unsafe queue, or when that cannot be told of one. */
    BulkOutcome chosen(List<Long> ids, Function<List<Long>, BulkOutcome> byIds) {
        if (origins.unsafe() == null && origins.staying().isEmpty()) {
            return byIds.apply(ids);
        }
        Set<Long> staying =
                origins.staying().isEmpty() ? Set.of() : targets.among(mbean, source, origins.staying(), ids);
        List<Long> rest = ids.stream().filter(id -> !staying.contains(id)).toList();
        if (origins.unsafe() != null && !rest.isEmpty()) {
            Set<Long> safe = origins.safe().isEmpty() ? Set.of() : targets.among(mbean, source, origins.safe(), rest);
            if (safe.size() < new HashSet<>(rest).size()) {
                targets.require(List.of(TargetCheck.refuses(
                        origins.unsafe().code(),
                        "At least one of the chosen messages is not known to have come from a queue that keeps it. "
                                + origins.unsafe().text())));
            }
        }
        BulkOutcome done = rest.isEmpty() ? BulkOutcome.accounted(0, List.of(), "", false) : byIds.apply(rest);
        return with(done, staying.size(), staying.stream().sorted().toList());
    }

    /** Retries what matches, message by message: the broker has no such operation up to 2.33 at least. */
    BulkOutcome matching(String selector, Function<String, List<Long>> list, Function<List<Long>, BulkOutcome> byIds) {
        requireSafe();
        long staying = staying(selector);
        List<Long> named = named(selector, staying);
        List<Long> ids = origins.safe().isEmpty()
                ? List.of()
                : list.apply(origins.staying().isEmpty() ? selector : and(selector, origins.safe()));
        return with(byIds.apply(ids), staying, named);
    }

    /** Retries every message with the broker's own operation, whose count has those in it that it left in place. */
    BulkOutcome all(LongSupplier retryMessages) {
        requireSafe();
        long before = staying("");
        List<Long> named = named("", before);
        if (before > 0
                && targets.attributes(mbean, source, "ScheduledCount")
                                .path("ScheduledCount")
                                .asLong()
                        > 0) {
            // It takes a scheduled message out before it looks for its queue, and does not put it back.
            targets.require(List.of(TargetCheck.refuses(
                    ErrorReasons.PRECONDITION_FAILED,
                    "The queue holds scheduled messages, and " + why()
                            + " The broker would lose sight of a message that is both." + CHOOSE)));
        }
        long counted = retryMessages.getAsLong();
        long stayed = before == 0 ? 0 : Math.max(before, staying(""));
        return with(BulkOutcome.accounted(Math.max(0, counted - stayed), List.of(), "", false), stayed, named);
    }

    private void requireSafe() {
        BulkNotice unsafe = origins.unsafe();
        if (unsafe != null) {
            targets.require(List.of(TargetCheck.refuses(unsafe.code(), unsafe.text() + CHOOSE)));
        }
    }

    private long staying(String selector) {
        return origins.staying().isEmpty() ? 0 : targets.count(mbean, source, and(selector, origins.staying()));
    }

    private List<Long> named(String selector, long staying) {
        return staying == 0 ? List.of() : targets.ids(mbean, source, and(selector, origins.staying()), NAMED);
    }

    /** The outcome of the others, with the messages that stay. */
    private BulkOutcome with(BulkOutcome others, long staying, List<Long> named) {
        if (staying == 0) {
            return others;
        }
        List<MessageRef> notDone = named.stream()
                .map(id -> new MessageRef(source, Shard.node(node.id()), String.valueOf(id)))
                .collect(Collectors.toCollection(ArrayList::new));
        notDone.addAll(others.notDone());
        String reason = staying + " of the messages stay in the queue: " + why()
                + (named.size() < staying ? " The first " + named.size() + " of them are named." : "")
                + (others.notDoneReason().isEmpty() ? "" : " " + others.notDoneReason());
        Count left =
                switch (others.left()) {
                    case Count.Exact(long value) -> Count.exact(value + staying);
                    case Count.Estimate(long value) -> Count.estimate(value + staying);
                    case Count.Unavailable unavailable -> unavailable;
                };
        return new BulkOutcome(
                others.done(),
                notDone,
                reason,
                others.end() == BulkEnd.COMPLETE ? BulkEnd.PARTIAL : others.end(),
                left,
                others.unknown(),
                others.mayRepeat());
    }

    private String why() {
        return origins.gone().isEmpty()
                ? "some messages do not say which queue they came from."
                : "some messages came from a queue that is gone (" + String.join(", ", origins.gone())
                        + "), or do not say which one.";
    }

    // ---- where the messages came from -----------------------------------------

    private Origins origins(Cluster cluster, String selector) {
        JsonNode groups = targets.single(
                        JolokiaRequest.exec(
                                mbean, "countMessages(java.lang.String,java.lang.String)", selector, ORIGINAL_QUEUE),
                        source)
                .valueParsed(cluster.mapper());
        Set<String> names =
                new LinkedHashSet<>(groups == null || !groups.isObject() ? Set.of() : groups.propertyNames());
        boolean unnamed = names.remove(NONE);
        if (unnamed) {
            addHidden(selector, names, cluster);
        }
        List<String> safe = new ArrayList<>();
        List<String> gone = new ArrayList<>();
        List<String> displaced = new ArrayList<>();
        BulkNotice unsafe = null;
        for (String name : names) {
            TargetCheck.Target target;
            try {
                target = targets.target(name);
            } catch (BrokerException e) {
                if (ErrorReasons.RESOURCE_GONE.equals(e.reason())) {
                    gone.add(name);
                    continue;
                }
                throw e;
            }
            Optional<BulkNotice> against = against(target);
            if (against.isPresent()) {
                unsafe = unsafe == null ? against.get() : unsafe;
                continue;
            }
            String from = ORIGINAL_QUEUE + " = " + quoted(name);
            if (TargetCheck.wildcard(target.address())) {
                // Its messages have the addresses they were sent to, and each of those reaches it.
                safe.add("(" + from + " AND " + ORIGINAL_ADDRESS + " IS NOT NULL)");
                continue;
            }
            String here = quoted(target.address());
            String direct = quoted(target.address() + "::" + name);
            safe.add("(" + from + " AND (" + ORIGINAL_ADDRESS + " = " + here + " OR " + ORIGINAL_ADDRESS + " = "
                    + direct + "))");
            displaced.add("(" + from + " AND " + ORIGINAL_ADDRESS + " <> " + here + " AND " + ORIGINAL_ADDRESS + " <> "
                    + direct + ")");
        }
        if (unsafe == null && !displaced.isEmpty()) {
            unsafe = displaced(and(selector, String.join(" OR ", displaced)), cluster);
        }
        String staying = "";
        if (unnamed || !gone.isEmpty()) {
            List<String> none = new ArrayList<>(List.of(ORIGINAL_QUEUE + " IS NULL", ORIGINAL_ADDRESS + " IS NULL"));
            gone.forEach(name -> none.add(ORIGINAL_QUEUE + " = " + quoted(name)));
            staying = String.join(" OR ", none);
        }
        return new Origins(String.join(" OR ", safe), staying, gone, unsafe);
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

    /** The broker sends a message to its original address, and drops it when its queue is on another one by now. */
    private @Nullable BulkNotice displaced(String selector, Cluster cluster) {
        JsonNode first = first(selector, cluster);
        if (first == null) {
            return null;
        }
        return TargetCheck.refuses(
                ErrorReasons.PRECONDITION_FAILED,
                "The queue " + property(first, ORIGINAL_QUEUE).orElse("")
                        + " that messages came from is on another address by now. The broker sends them to their original"
                        + " address, " + property(first, ORIGINAL_ADDRESS).orElse("") + ", and would lose them.");
    }

    /**
     * Adds the origins that the broker's groups do not name. Up to 2.33 at least, the messages that came over AMQP are all in
     * the group {@code null}, although a filter finds them by their origin and a browse shows it.
     */
    private void addHidden(String selector, Set<String> names, Cluster cluster) {
        while (true) {
            StringBuilder others = new StringBuilder(ORIGINAL_QUEUE).append(" IS NOT NULL");
            names.forEach(name ->
                    others.append(" AND ").append(ORIGINAL_QUEUE).append(" <> ").append(quoted(name)));
            JsonNode row = first(and(selector, others.toString()), cluster);
            if (row == null) {
                return;
            }
            Optional<String> origin = property(row, ORIGINAL_QUEUE);
            if (origin.isEmpty() || !names.add(origin.get())) {
                targets.require(List.of(TargetCheck.refuses(
                        ErrorReasons.PRECONDITION_FAILED,
                        "The broker does not say which queue some of the messages came from, so it cannot be told"
                                + " whether that one can lose them.")));
            }
        }
    }

    private @Nullable JsonNode first(String selector, Cluster cluster) {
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
