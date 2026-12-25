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
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;
import java.util.function.LongSupplier;
import java.util.stream.Collectors;
import java.util.stream.Stream;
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

    /** How many messages at the front of the queue are looked at for chosen ones, before a filter looks through all. */
    private static final int FRONT = 1_000;

    /** How many of the messages that stay are named. */
    private static final int NAMED = 1_000;

    private static final String CHOSEN =
            "At least one of the chosen messages is not known to have come from a queue that keeps it. %s";

    private static final String CHOOSE =
            " Nothing was retried. Messages that came from other queues can be retried when they are chosen by id.";

    private final NodeHandle node;
    private final ResourceId source;
    private final String mbean;
    private final TargetCheck targets;
    private final Cluster cluster;

    /** Where a message came from, as far as it says so. */
    private record Origin(Optional<String> queue, Optional<String> address) {}

    /** The queues that messages came from, as far as they are known. */
    private final Set<String> names = new LinkedHashSet<>();
    /** The queues that keep what is sent to them, each with its address. */
    private final Map<String, String> safe = new LinkedHashMap<>();
    /** The queues that messages came from and that are gone. */
    private final List<String> gone = new ArrayList<>();
    /** Whether some messages do not say where they came from. */
    private boolean unknownOrigin;
    /** What stands against the first queue that can lose messages. */
    private @Nullable BulkNotice unsafe;

    Retry(Cluster cluster, NodeHandle node, Deadline deadline, ResourceId source, String mbean) {
        this.node = node;
        this.source = source;
        this.mbean = mbean;
        this.targets = new TargetCheck(cluster, node, deadline);
        this.cluster = cluster;
    }

    /**
     * Retries chosen messages: refused when one came from an unsafe queue, or when that cannot be told of one. Artemis has
     * no filter on a message's id, so they are looked for at the front of the queue, where the ones that people choose
     * mostly are, and only when one is not there are the origins of all messages looked for.
     */
    BulkOutcome chosen(List<Long> ids, Function<List<Long>, BulkOutcome> byIds) {
        Map<Long, Origin> origins = front(ids);
        origins.values().stream().distinct().forEach(this::learn);
        requireSafe(CHOSEN);
        Set<Long> stay = origins.entrySet().stream()
                .filter(found -> stays(found.getValue()))
                .map(Map.Entry::getKey)
                .collect(Collectors.toCollection(HashSet::new));
        List<Long> behind = ids.stream().filter(id -> !origins.containsKey(id)).toList();
        boolean hidden = false;
        if (!behind.isEmpty()) {
            hidden = hidesSome();
            findOrigins("");
            if (!staying().isEmpty()) {
                stay.addAll(targets.among(mbean, source, staying(), behind));
            }
        }
        Set<Long> missing =
                missing(behind.stream().filter(id -> !stay.contains(id)).toList(), hidden);
        List<Long> rest = ids.stream()
                .filter(id -> !stay.contains(id) && !missing.contains(id))
                .toList();
        BulkOutcome done = rest.isEmpty() ? BulkOutcome.accounted(0, List.of(), "", false) : byIds.apply(rest);
        return with(
                done,
                Count.exact(stay.size()),
                stay.stream().sorted().toList(),
                missing.stream().sorted().toList());
    }

    /**
     * Retries everything that the selector matches. The ids are listed before the origins are looked for, so a message that
     * arrives in between is not retried unchecked. That is too slow for all messages of a long queue: by id the broker
     * writes each to its disk alone. There its own operation for all messages is used, which takes those with it that just
     * arrived. It is not used when some stay, because it counts those as retried and loses sight of a scheduled one
     * among them.
     *
     * @param retryMessages the broker's operation for all messages; up to 2.44 at least there is none with a filter
     * @param list lists the messages that match a filter
     * @param byIds retries the listed messages one by one
     */
    BulkOutcome matching(
            String selector,
            LongSupplier retryMessages,
            Function<String, TargetCheck.Listed> list,
            Function<TargetCheck.Listed, BulkOutcome> byIds) {
        TargetCheck.Listed all = selector.isEmpty() ? few() : list.apply(selector);
        groups(selector);
        findOrigins(selector);
        requireSafe("%s" + CHOOSE);
        if (staying().isEmpty()) {
            return all == null
                    ? BulkOutcome.accounted(retryMessages.getAsLong(), List.of(), "", false)
                    : byIds.apply(all);
        }
        String stay = and(selector, staying());
        TargetCheck.Listed named = targets.ids(mbean, source, stay, NAMED);
        BulkOutcome others = safe.isEmpty()
                ? BulkOutcome.accounted(0, List.of(), "", false)
                : byIds.apply(list.apply(and(selector, going())));
        Count staying;
        if (named.ids().size() == NAMED) {
            staying = stillThere(stay);
        } else {
            staying = named.whole()
                    ? Count.exact(named.ids().size())
                    : Count.estimate(named.ids().size());
        }
        return with(others, staying, named.ids(), List.of());
    }

    /** Counted last, because it takes time that the retry needs, and never at the cost of the outcome. */
    private Count stillThere(String stay) {
        try {
            return targets.count(mbean, source, stay);
        } catch (BrokerException e) {
            return Count.unavailable("The messages that stay could not be counted: " + e.getMessage());
        }
    }

    /** All messages of the queue when one look at it gives them, or null. A scheduled message is not seen that way. */
    private TargetCheck.@Nullable Listed few() {
        JsonNode queue = targets.attributes(mbean, source, "MessageCount", "ScheduledCount");
        if (queue.path("MessageCount").asLong() >= ArtemisMessages.PAGE_CAP
                || queue.path("ScheduledCount").asLong() > 0) {
            return null;
        }
        TargetCheck.Listed listed = targets.ids(mbean, source, "", ArtemisMessages.PAGE_CAP);
        return listed.whole() ? listed : null;
    }

    /**
     * Those of the messages that are not found among the ones that a retry brings back. The queue can shift while it is
     * read, and a browse shows no message that is scheduled or held by a consumer. The broker would count one that stays
     * as retried and could lose one from an unsafe queue, so they are not tried. Refuses when one is there and nothing
     * says that its queue is safe.
     *
     * <p>They are not looked for, which is slow in a long queue, when every message came from a safe queue and the queue
     * hides none: then each of them is safe or gone, and the broker says itself which it does not have.
     *
     * @param hidden whether the queue hid a message before the origins were looked for
     */
    private Set<Long> missing(List<Long> ids, boolean hidden) {
        if (ids.isEmpty() || !hidden && unsafe == null && staying().isEmpty() && !hidesSome()) {
            return Set.of();
        }
        Set<Long> missing = new HashSet<>(ids);
        if (!safe.isEmpty()) {
            missing.removeAll(targets.among(mbean, source, going(), ids));
        }
        if (unsafe != null
                && !missing.isEmpty()
                && !targets.among(mbean, source, "", missing).isEmpty()) {
            requireSafe(CHOSEN);
        }
        return missing;
    }

    /** Whether the queue has messages that a browse does not show, so that nothing says where they came from. */
    private boolean hidesSome() {
        JsonNode queue = targets.attributes(mbean, source, "ScheduledCount", "DeliveringCount");
        return queue.path("ScheduledCount").asLong(1) > 0
                || queue.path("DeliveringCount").asLong(1) > 0;
    }

    private void requireSafe(String text) {
        BulkNotice against = unsafe;
        if (against != null) {
            targets.require(List.of(TargetCheck.refuses(against.code(), text.formatted(against.text()))));
        }
    }

    /** The outcome of the others, with the messages that stay and the chosen ones that were not found. */
    private BulkOutcome with(BulkOutcome others, Count staying, List<Long> named, List<Long> missing) {
        if (named.isEmpty() && missing.isEmpty()) {
            return others;
        }
        List<MessageRef> notDone = Stream.concat(named.stream(), missing.stream())
                .map(id -> new MessageRef(source, Shard.node(node.id()), String.valueOf(id)))
                .collect(Collectors.toCollection(ArrayList::new));
        notDone.addAll(others.notDone());
        List<String> reasons = new ArrayList<>();
        if (!named.isEmpty()) {
            reasons.add((named.size() < NAMED ? named.size() : "At least " + NAMED)
                    + " of the messages stay in the queue: " + why()
                    + (named.size() < NAMED ? "" : " The first " + NAMED + " of them are named."));
        }
        if (!missing.isEmpty()) {
            reasons.add(missing.size()
                    + " of the messages were not found in the queue: taken, scheduled or held by a consumer,"
                    + " or the queue changed while it was read.");
        }
        if (!others.notDoneReason().isEmpty()) {
            reasons.add(others.notDoneReason());
        }
        Count left = ArtemisMessages.sum(others.left(), staying);
        return new BulkOutcome(
                others.done(),
                notDone,
                String.join(" ", reasons),
                others.end() == BulkEnd.COMPLETE ? BulkEnd.PARTIAL : others.end(),
                missing.isEmpty() ? left : ArtemisMessages.sum(left, Count.estimate(missing.size())),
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

    /** The origins of those of the messages that are at the front of the queue and say them in full. */
    private Map<Long, Origin> front(List<Long> ids) {
        Set<Long> wanted = Set.copyOf(ids);
        Map<Long, Origin> found = new HashMap<>();
        for (int page = 1; page * ArtemisMessages.PAGE_CAP <= FRONT && found.size() < wanted.size(); page++) {
            List<JsonNode> rows = targets.rows(mbean, source, "", page, ArtemisMessages.PAGE_CAP);
            for (JsonNode row : rows) {
                long id = BrowseRows.num(row, "messageID");
                Origin origin = origin(row);
                if (wanted.contains(id) && !cut(origin.queue()) && !cut(origin.address())) {
                    found.put(id, origin);
                }
            }
            if (rows.size() < ArtemisMessages.PAGE_CAP) {
                break;
            }
        }
        return found;
    }

    /** Whether the broker cut a long value off. */
    private static boolean cut(Optional<String> value) {
        return value.filter(text -> BrowseRows.TRUNCATION_MARKER.matcher(text).find())
                .isPresent();
    }

    /**
     * Has the broker group the messages by their queue, which is only a start: up to 2.44 at least it looks at the first
     * 200 only, and up to 2.33 at least it does not name the queue of one that came over AMQP.
     */
    private void groups(String selector) {
        JsonNode groups = targets.single(
                        JolokiaRequest.exec(
                                mbean, "countMessages(java.lang.String,java.lang.String)", selector, ORIGINAL_QUEUE),
                        source)
                .valueParsed(cluster.mapper());
        if (groups != null && groups.isObject()) {
            groups.propertyNames().stream()
                    .filter(name -> !name.equals(NONE) && names.add(name))
                    .forEach(this::add);
        }
    }

    /**
     * Learns every origin among the messages that match. A browse with a filter sees every message, so the first one of an
     * origin that is not known yet is asked for until there is none.
     */
    private void findOrigins(String selector) {
        while (true) {
            List<JsonNode> message = targets.rows(mbean, source, and(selector, unexplained()), 1, 1);
            if (message.isEmpty()) {
                return;
            }
            if (!learn(origin(message.getFirst()))) {
                targets.require(List.of(TargetCheck.refuses(
                        ErrorReasons.PRECONDITION_FAILED,
                        "The broker does not say which queue some of the messages came from, so it cannot be told"
                                + " whether that one can lose them.")));
            }
        }
    }

    /** Takes in where a message came from; false when that says nothing new. */
    private boolean learn(Origin origin) {
        if (origin.queue().isEmpty() || origin.address().isEmpty()) {
            boolean before = unknownOrigin;
            unknownOrigin = true;
            return !before;
        }
        String queue = origin.queue().get();
        boolean added = names.add(queue);
        if (added) {
            add(queue);
        }
        String address = safe.get(queue);
        if (unsafe == null
                && address != null
                && !reaches(queue, address, origin.address().get())) {
            unsafe = TargetCheck.refuses(
                    ErrorReasons.PRECONDITION_FAILED,
                    "The queue " + queue + " that messages came from is on another address by now. The broker sends"
                            + " them to their original address, "
                            + origin.address().get() + ", and would lose them.");
            return true;
        }
        return added;
    }

    /** Whether the broker leaves a message in place, of an origin that was learnt. */
    private boolean stays(Origin origin) {
        return origin.queue().isEmpty()
                || origin.address().isEmpty()
                || gone.contains(origin.queue().get());
    }

    /** The messages that nothing is known about yet, by the origins that are known. */
    private String unexplained() {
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
            safe.forEach((name, address) -> parts.add(
                    "(" + ORIGINAL_QUEUE + " = " + quoted(name) + " AND NOT " + reaches(name, address) + ")"));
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
        safe.put(name, target.address());
    }

    /**
     * Whether a message sent to the original address reaches the queue. The messages of a wildcard address have the
     * addresses they were sent to, and each of those reaches it.
     */
    private static boolean reaches(String queue, String address, String original) {
        return TargetCheck.wildcard(address) || original.equals(address) || original.equals(address + "::" + queue);
    }

    /** The same as a filter. */
    private static String reaches(String queue, String address) {
        return TargetCheck.wildcard(address)
                ? "(" + ORIGINAL_ADDRESS + " IS NOT NULL)"
                : "(" + ORIGINAL_ADDRESS + " = " + quoted(address) + " OR " + ORIGINAL_ADDRESS + " = "
                        + quoted(address + "::" + queue) + ")";
    }

    /** The messages that a retry brings back, as a filter. */
    private String going() {
        return safe.entrySet().stream()
                .map(e -> "(" + ORIGINAL_QUEUE + " = " + quoted(e.getKey()) + " AND "
                        + reaches(e.getKey(), e.getValue()) + ")")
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

    private static Origin origin(JsonNode row) {
        JsonNode properties = row.path("StringProperties");
        return new Origin(property(properties, ORIGINAL_QUEUE), property(properties, ORIGINAL_ADDRESS));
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
