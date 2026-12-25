package io.github.sudoitir.openbroker.artemis.internal;

import io.github.sudoitir.openbroker.BrokerException;
import io.github.sudoitir.openbroker.Deadline;
import io.github.sudoitir.openbroker.Dispatch;
import io.github.sudoitir.openbroker.ErrorReasons;
import io.github.sudoitir.openbroker.Status;
import io.github.sudoitir.openbroker.artemis.ArtemisKinds;
import io.github.sudoitir.openbroker.artemis.JolokiaRequest;
import io.github.sudoitir.openbroker.artemis.JolokiaResponse;
import io.github.sudoitir.openbroker.messaging.BulkNotice;
import io.github.sudoitir.openbroker.messaging.Count;
import io.github.sudoitir.openbroker.messaging.MessageAction;
import io.github.sudoitir.openbroker.model.ResourceId;
import io.github.sudoitir.openbroker.model.ResourcePath;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.regex.Pattern;
import org.jspecify.annotations.Nullable;
import tools.jackson.databind.JsonNode;

/** Whether what an action sends messages to can lose them, read before any message is taken (ADR-0059). */
final class TargetCheck {

    private static final Set<String> LOSES_OR_FAILS = Set.of("DROP", "FAIL");

    private final Cluster cluster;
    private final NodeHandle node;
    private final Deadline deadline;
    /** The MBeans of the broker's diverts, read when they are first needed. */
    private @Nullable List<String> diverts;

    TargetCheck(Cluster cluster, NodeHandle node, Deadline deadline) {
        this.cluster = cluster;
        this.node = node;
        this.deadline = deadline;
    }

    /**
     * Fails {@code FAILED_PRECONDITION} when the action would send a message to a target that can lose it. A retry has a
     * target for each message: {@link Retry} checks it.
     *
     * @param selector the messages it acts on, or empty for every message
     */
    void require(MessageAction action, ResourceId source, String sourceMBean, String selector) {
        switch (action) {
            case MessageAction.Move(ResourceId to) -> require(queue(to));
            case MessageAction.Copy(ResourceId to) -> require(queue(to));
            case MessageAction.DeadLetter d -> require(deadLetter(source, sourceMBean, selector));
            case MessageAction.Retry r -> throw new IllegalStateException("A retry is checked by its messages.");
            case MessageAction.Delete d -> {
                // It sends nothing anywhere.
            }
        }
    }

    void require(List<BulkNotice> notices) {
        for (BulkNotice notice : notices) {
            if (notice.refuses()) {
                throw Errors.of(
                        Status.FAILED_PRECONDITION,
                        BulkNotice.TARGET_LIMIT.equals(notice.code())
                                ? ErrorReasons.DESTINATION_FULL
                                : ErrorReasons.PRECONDITION_FAILED,
                        Dispatch.NOT_SENT,
                        node.id(),
                        notice.text(),
                        (Throwable) null);
            }
        }
    }

    /**
     * What stands against a dead-lettering. The broker gives a message to every multicast queue of the dead-letter address
     * and to one of its anycast queues, each time without those whose filter does not match. When no queue takes it, it is
     * deleted. So it is safe when one queue is sure to take every message and to keep it; what the others do is only said.
     */
    List<BulkNotice> deadLetter(ResourceId source, String sourceMBean, String selector) {
        JsonNode settings = settings(sourceMBean, source);
        String address = settings.path("deadLetterAddress").asString("");
        if (address.isEmpty()) {
            return List.of(refuses(
                    ErrorReasons.PRECONDITION_FAILED,
                    "The queue has no dead-letter address: the broker would delete the messages."));
        }
        Optional<String> divert = exclusiveDivert(address);
        if (divert.isPresent()) {
            return List.of(diverted("The dead-letter address " + address, divert.get()));
        }
        String from = Cluster.key(sourceMBean, "address");
        // The broker creates it when it is missing, for the messages that were sent to this address.
        String created = settings.path("autoCreateDeadLetterResources").asBoolean(false) && !from.equals(address)
                ? settings.path("deadLetterQueuePrefix").asString("")
                        + from
                        + settings.path("deadLetterQueueSuffix").asString("")
                : "";
        List<Target> targets = cluster.queuesOf(node, address, deadline).stream()
                .map(this::target)
                .toList();
        if (targets.isEmpty() && created.isEmpty()) {
            return List.of(refuses(
                    ErrorReasons.PRECONDITION_FAILED,
                    "The dead-letter address " + address + " has no queue: the broker would delete the messages."));
        }
        List<BulkNotice> notices = new ArrayList<>();
        boolean kept = keepsAll(targets, "");
        if (!kept && !created.isEmpty()) {
            String filter = Retry.ORIGINAL_ADDRESS + " = '" + from + "'";
            boolean keeps;
            if (targets.stream().anyMatch(t -> t.name().equals(created))) {
                keeps = keepsAll(targets, filter);
            } else {
                notices.addAll(toCreate(created, address, sourceMBean, source));
                keeps = notices.stream().noneMatch(BulkNotice::refuses);
            }
            if (keeps) {
                String others = Retry.and(selector, "AMQAddress <> " + Retry.quoted(from));
                if (page(sourceMBean, source, others, 1, 1).isEmpty()) {
                    kept = true;
                } else {
                    notices.add(refuses(
                            ErrorReasons.PRECONDITION_FAILED,
                            "The dead-letter queue that the broker creates, " + created
                                    + ", takes only what was sent to the"
                                    + " address " + from + ". Some of the messages were sent to another one, or to the"
                                    + " queue itself (address::queue): the broker would delete them."));
                }
            }
        }
        for (Target target : targets) {
            for (BulkNotice notice : target.notices()) {
                notices.add(new BulkNotice(
                        notice.code(),
                        notice.refuses() && !kept,
                        "The queue " + target.name() + " of the dead-letter address: " + notice.text()));
            }
        }
        if (!kept && notices.stream().noneMatch(BulkNotice::refuses)) {
            notices.add(refuses(
                    ErrorReasons.PRECONDITION_FAILED,
                    "Every queue of the dead-letter address " + address
                            + " has a filter: the broker would delete the messages that match none of them."));
        }
        return notices;
    }

    /** What stands against the dead-letter queue that the broker would create on the address, by the address's defaults. */
    private List<BulkNotice> toCreate(String name, String address, String sourceMBean, ResourceId source) {
        if (cluster.hasQueue(node, name, deadline)) {
            return List.of(refuses(
                    ErrorReasons.PRECONDITION_FAILED,
                    "The queue " + name + " is on another address, so the broker does not create it on the dead-letter"
                            + " address " + address + ": it would delete the messages."));
        }
        List<BulkNotice> notices = new ArrayList<>();
        JsonNode settings = settings(ArtemisMessages.addressSettings(sourceMBean, address), source);
        address(settings, notices);
        String defaults = "";
        if (settings.path("defaultRingSize").asLong(-1) >= 0) {
            defaults = "a ring queue (default-ring-size), which drops its oldest message when it is full.";
        } else if (settings.path("defaultLastValueQueue").asBoolean(false)
                || !settings.path("defaultLastValueKey").asString("").isEmpty()) {
            defaults = "a last-value queue, where a message replaces the one with the same key.";
        } else if (settings.path("defaultPurgeOnNoConsumers").asBoolean(false)) {
            defaults = "one that keeps messages only while it has a consumer (default-purge-on-no-consumers).";
        }
        if (!defaults.isEmpty()) {
            notices.add(refuses(
                    ErrorReasons.PRECONDITION_FAILED,
                    "The dead-letter queue that the broker creates, " + name + ", would be " + defaults));
        }
        return notices;
    }

    /** Whether one of the queues is sure to take and keep every message that matches the filter, or every one if empty. */
    private static boolean keepsAll(List<Target> targets, String filter) {
        List<Target> anycast = targets.stream().filter(Target::anycast).toList();
        return targets.stream().anyMatch(t -> !t.anycast() && t.keeps() && t.takes(filter))
                || (anycast.stream().allMatch(Target::keeps) && anycast.stream().anyMatch(t -> t.takes(filter)));
    }

    /**
     * The name of an exclusive divert on the address: it takes the messages before any queue of the address does. For a
     * wildcard address, also of one on an address that it covers.
     */
    Optional<String> exclusiveDivert(String address) {
        List<String> all = diverts;
        if (all == null) {
            all = cluster.diverts(node, deadline);
            diverts = all;
        }
        for (String mbean : all) {
            String on = Cluster.key(mbean, "address");
            if (covers(on, address) || covers(address, on)) {
                JsonNode divert = attributes(
                        mbean,
                        new ResourceId(ArtemisKinds.DIVERT, ResourcePath.of(Cluster.key(mbean, "divert"))),
                        "UniqueName",
                        "Exclusive");
                if (divert.path("Exclusive").asBoolean(false)) {
                    return Optional.of(divert.path("UniqueName").asString(""));
                }
            }
        }
        return Optional.empty();
    }

    /** Whether an address, which can have the wildcards of the broker's default syntax, covers another one. */
    static boolean covers(String pattern, String address) {
        if (!wildcard(pattern)) {
            return pattern.equals(address);
        }
        StringBuilder regex = new StringBuilder();
        for (String word : pattern.split("\\.", -1)) {
            switch (word) {
                case "#" -> regex.append("(\\.[^.]+)*");
                case "*" -> regex.append("\\.[^.]+");
                default -> regex.append("\\.").append(Pattern.quote(word));
            }
        }
        return Pattern.matches(regex.toString(), "." + address);
    }

    static boolean wildcard(String address) {
        return address.contains("*") || address.contains("#");
    }

    static BulkNotice diverted(String what, String divert) {
        return refuses(
                ErrorReasons.PRECONDITION_FAILED,
                what + " has the exclusive divert " + divert + ": it sends the messages elsewhere.");
    }

    /** A queue that messages would go to, and what stands against it. */
    record Target(String name, String address, boolean anycast, String filter, List<BulkNotice> notices) {

        boolean keeps() {
            return notices.stream().noneMatch(BulkNotice::refuses);
        }

        boolean takes(String matching) {
            return filter.isEmpty() || filter.equals(matching);
        }
    }

    List<BulkNotice> queue(ResourceId target) {
        return target(target.name()).notices();
    }

    /** Reads a queue, and once more when it was deleted and created again since its MBean was found. */
    Target target(String name) {
        try {
            return readTarget(name);
        } catch (BrokerException e) {
            if (!ErrorReasons.RESOURCE_GONE.equals(e.reason()) || e.dispatch() == Dispatch.NOT_SENT) {
                throw e;
            }
            cluster.forgetQueue(node, name);
            return readTarget(name);
        }
    }

    /** In each refused case the broker answers that it moved the message, or keeps it out of reach until a restart. */
    private Target readTarget(String name) {
        ResourceId target = new ResourceId(ArtemisKinds.QUEUE, ResourcePath.of(name));
        List<BulkNotice> notices = new ArrayList<>();
        String mbean = cluster.queueMBean(node, name, deadline);
        JsonNode queue = attributes(
                mbean, target, "RingSize", "LastValue", "PurgeOnNoConsumers", "Enabled", "ConsumerCount", "Filter");
        if (queue.path("RingSize").asLong(-1) >= 0) {
            notices.add(refuses(
                    BulkNotice.TARGET_LIMIT,
                    "The target is a ring queue: when it is full it drops its oldest message."));
        }
        if (queue.path("LastValue").asBoolean(false)) {
            notices.add(refuses(
                    ErrorReasons.PRECONDITION_FAILED,
                    "The target is a last-value queue: a message replaces the one with the same key."));
        }
        if (!queue.path("Enabled").asBoolean(true)) {
            notices.add(refuses(
                    ErrorReasons.PRECONDITION_FAILED, "The target is disabled: the broker drops what is moved to it."));
        }
        if (queue.path("PurgeOnNoConsumers").asBoolean(false)
                && queue.path("ConsumerCount").asLong() == 0) {
            notices.add(
                    refuses(
                            ErrorReasons.PRECONDITION_FAILED,
                            "The target keeps messages only while it has a consumer (purge-on-no-consumers), and it has none."));
        }
        address(settings(mbean, target), notices);
        return new Target(
                name,
                Cluster.key(mbean, "address"),
                "anycast".equalsIgnoreCase(Cluster.key(mbean, "routing-type")),
                queue.path("Filter").asString(""),
                notices);
    }

    private void address(JsonNode settings, List<BulkNotice> notices) {
        if (LOSES_OR_FAILS.contains(settings.path("addressFullMessagePolicy").asString(""))) {
            notices.add(refuses(
                    BulkNotice.TARGET_LIMIT,
                    "The target's address-full-policy is "
                            + settings.path("addressFullMessagePolicy").asString("")
                            + ": when the address is full, the broker "
                            + fullEffect(
                                    settings.path("addressFullMessagePolicy").asString(""))));
        }
        boolean pageLimit = settings.path("pageLimitBytes").asLong(-1) >= 0
                || settings.path("pageLimitMessages").asLong(-1) >= 0;
        if (pageLimit
                && LOSES_OR_FAILS.contains(
                        settings.path("pageFullMessagePolicy").asString(""))) {
            notices.add(refuses(
                    BulkNotice.TARGET_LIMIT,
                    "The target's page-full-policy is "
                            + settings.path("pageFullMessagePolicy").asString("")
                            + ": when its page limit is reached, the broker "
                            + fullEffect(settings.path("pageFullMessagePolicy").asString(""))));
        }
        if (LOSES_OR_FAILS.contains(settings.path("diskFullMessagePolicy").asString(""))) {
            notices.add(refuses(
                    BulkNotice.TARGET_LIMIT,
                    "The target's disk-full-policy is "
                            + settings.path("diskFullMessagePolicy").asString("")
                            + ": when the disk is full, the broker "
                            + fullEffect(settings.path("diskFullMessagePolicy").asString(""))));
        }
        if (settings.path("expiryDelay").asLong(-1) >= 0
                || settings.path("maxExpiryDelay").asLong(-1) >= 0) {
            notices.add(new BulkNotice(
                    BulkNotice.TARGET_EXPIRES, false, "The target's address settings give messages an expiry time."));
        }
    }

    private static String fullEffect(String policy) {
        return policy.equals("DROP")
                ? "drops a moved message and reports it as moved."
                : "refuses a moved message and keeps it from the source's consumers until it restarts.";
    }

    static BulkNotice refuses(String code, String text) {
        return new BulkNotice(code, true, text);
    }

    JsonNode attributes(String mbean, ResourceId queue, String... names) {
        JsonNode value = single(JolokiaRequest.read(mbean, names), queue).value();
        if (value == null || !value.isObject()) {
            throw Errors.badResponse(node.id(), "The broker did not return the attributes that were asked for.", null);
        }
        return value;
    }

    JsonNode settings(String mbean, ResourceId queue) {
        return settings(ArtemisMessages.addressSettings(mbean), queue);
    }

    private JsonNode settings(JolokiaRequest request, ResourceId queue) {
        JsonNode value = single(request, queue).valueParsed(cluster.mapper());
        if (value == null || !value.isObject()) {
            throw Errors.badResponse(node.id(), "The broker did not return the address settings of a queue.", null);
        }
        return value;
    }

    /**
     * How many messages of the queue match. Up to 2.44 the broker looks at the first 200 messages only, or at as many as its
     * address settings say, so it is asked whether there is one more match than it counted. When there is, and a second
     * count does not explain it, the last match is searched for: each look reads the queue from the front, and there are
     * as many as the length of the queue has binary digits. The search ends without a number when half of the call's time
     * is used, and a look that is under way then when three quarters are.
     */
    Count count(String mbean, ResourceId queue, String selector) {
        long counted = counted(mbean, queue, selector);
        if (selector.isEmpty()) {
            return Count.exact(counted);
        }
        Clock clock = cluster.options().clock();
        Duration left = deadline.remaining(clock);
        Deadline enough = Deadline.after(left.dividedBy(2), clock);
        // Sooner than the call's own, so that there is time to say what is known.
        Deadline last = Deadline.after(left.multipliedBy(3).dividedBy(4), clock);
        long[] atLeast = {counted};
        try {
            return new TargetCheck(cluster, node, last).search(mbean, queue, selector, atLeast, enough);
        } catch (BrokerException e) {
            // A request that is cut off by the deadline, or by the connection's own timeout, says that the broker did
            // not
            // answer.
            if (e.status() != Status.DEADLINE_EXCEEDED && !last.expired(clock) && !JolokiaClient.unanswered(e)) {
                throw e;
            }
            return noTime(atLeast[0]);
        }
    }

    private long counted(String mbean, ResourceId queue, String selector) {
        JsonNode value = single(JolokiaRequest.exec(mbean, "countMessages(java.lang.String)", selector), queue)
                .value();
        return value == null ? 0 : value.asLong();
    }

    private static Count noTime(long atLeast) {
        return Count.unavailable("At least " + atLeast + " messages match. Up to 2.44 Artemis counts what matches among"
                + " the first messages of a queue only, and there was no time to look at all of them.");
    }

    /** @param atLeast how many are known to match, which this raises as it goes */
    private Count search(String mbean, ResourceId queue, String selector, long[] atLeast, Deadline enough) {
        if (!matches(mbean, queue, selector, atLeast[0] + 1)) {
            return Count.exact(atLeast[0]);
        }
        // One can have arrived since. A broker that stops at its page size never counts more than that.
        long again = counted(mbean, queue, selector);
        if (again > ArtemisMessages.PAGE_CAP) {
            OptionalLong size = pageSize(mbean, queue);
            if (size.isPresent() && again > size.getAsLong()) {
                return Count.exact(again);
            }
        }
        long low = Math.max(atLeast[0] + 1, again);
        long high =
                attributes(mbean, queue, "MessageCount").path("MessageCount").asLong();
        while (low < high) {
            atLeast[0] = low;
            if (enough.expired(cluster.options().clock())) {
                return noTime(low);
            }
            long middle = low + (high - low + 1) / 2;
            if (matches(mbean, queue, selector, middle)) {
                low = middle;
            } else {
                high = middle - 1;
            }
        }
        atLeast[0] = low;
        // The queue can change between two looks. A page that has the last match and is not full is all of it in one
        // look.
        int size = 2;
        while (low % size == 0) {
            size++;
        }
        int last = page(mbean, queue, selector, (int) (low / size) + 1, size).size();
        return last > 0 && last < size ? Count.exact(low / size * size + last) : Count.estimate(low);
    }

    /**
     * How many messages the broker looks at for a count up to 2.44, or empty when the account may not read the address
     * settings. They say it only when it is set.
     */
    OptionalLong pageSize(String mbean, ResourceId queue) {
        try {
            return OptionalLong.of(
                    settings(mbean, queue).path("managementBrowsePageSize").asLong(ArtemisMessages.PAGE_CAP));
        } catch (BrokerException e) {
            // Jolokia gives the broker's refusal as any failed call, without a status of its own.
            if (e.dispatch() != Dispatch.REJECTED || ErrorReasons.RESOURCE_GONE.equals(e.reason())) {
                throw e;
            }
            return OptionalLong.empty();
        }
    }

    /** Whether at least so many messages match. */
    boolean matches(String mbean, ResourceId queue, String selector, long atLeast) {
        return !page(mbean, queue, selector, Math.toIntExact(atLeast), 1).isEmpty();
    }

    /**
     * Ids of messages, each once.
     *
     * @param whole whether one look at the queue gave all of them. Over several looks, a message that leaves the front in
     *     between moves the others up, and one of them can be missing
     */
    record Listed(List<Long> ids, boolean whole) {}

    /**
     * The ids of the messages that match, from the front of the queue, and at most {@code most} of them. The broker's own
     * list looks at the first messages of the queue only, so they are browsed page by page. Scheduled messages are not
     * among them.
     */
    Listed ids(String mbean, ResourceId queue, String selector, int most) {
        // A message that is put back at the front moves the others down, and one of them is listed again.
        Set<Long> ids = new LinkedHashSet<>();
        int page = 1;
        while (ids.size() < most) {
            List<Long> found = page(mbean, queue, selector, page, ArtemisMessages.PAGE_CAP);
            ids.addAll(found);
            if (found.size() < ArtemisMessages.PAGE_CAP) {
                break;
            }
            page++;
        }
        return new Listed(ids.stream().limit(most).toList(), page == 1);
    }

    /** Those of {@code wanted} that match. */
    Set<Long> among(String mbean, ResourceId queue, String selector, Collection<Long> wanted) {
        Set<Long> missing = new HashSet<>(wanted);
        Set<Long> matching = new HashSet<>();
        for (int page = 1; !missing.isEmpty(); page++) {
            List<Long> found = page(mbean, queue, selector, page, ArtemisMessages.PAGE_CAP);
            for (Long id : found) {
                if (missing.remove(id)) {
                    matching.add(id);
                }
            }
            if (found.size() < ArtemisMessages.PAGE_CAP) {
                break;
            }
        }
        return matching;
    }

    private List<Long> page(String mbean, ResourceId queue, String selector, int page, int size) {
        return rows(mbean, queue, selector, page, size).stream()
                .map(row -> BrowseRows.num(row, "messageID"))
                .toList();
    }

    /** A page of the messages that match, as the broker describes them. */
    List<JsonNode> rows(String mbean, ResourceId queue, String selector, int page, int size) {
        JsonNode rows = single(
                        JolokiaRequest.exec(mbean, "browse(int,int,java.lang.String)", page, size, selector), queue)
                .valueParsed(cluster.mapper());
        List<JsonNode> out = new ArrayList<>();
        if (rows != null) {
            rows.forEach(out::add);
        }
        return out;
    }

    JolokiaResponse single(JolokiaRequest request, ResourceId queue) {
        JolokiaResponse res = cluster.jolokia(node).single(request, deadline, Optional.of(queue));
        if (!res.ok()) {
            throw Errors.refusal(node.id(), res, request.operation() == null ? "read" : request.operation());
        }
        return res;
    }
}
