package io.github.sudoitir.openbroker.rabbitmq.messaging;

import io.github.sudoitir.openbroker.BrokerException;
import io.github.sudoitir.openbroker.Deadline;
import io.github.sudoitir.openbroker.ErrorReasons;
import io.github.sudoitir.openbroker.messaging.BulkNotice;
import io.github.sudoitir.openbroker.messaging.BulkPreview;
import io.github.sudoitir.openbroker.messaging.Count;
import io.github.sudoitir.openbroker.messaging.Guarantee;
import io.github.sudoitir.openbroker.model.ResourceId;
import io.github.sudoitir.openbroker.rabbitmq.admin.RabbitMqCluster;
import io.github.sudoitir.openbroker.rabbitmq.admin.RabbitMqErrors;
import io.github.sudoitir.openbroker.rabbitmq.amqp.AmqpCalls;
import io.github.sudoitir.openbroker.rabbitmq.amqp.AmqpConnections;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import tools.jackson.databind.JsonNode;

/**
 * What a move between two queues meets, read from the broker: the room in the target, who else takes from the source,
 * and what has to be refused. A preview shows it, and the move reads it again when it starts.
 *
 * @param source the queue the messages leave
 * @param target the queue they go to
 * @param maximum the most messages asked for
 * @param quorum whether the source is a quorum queue
 * @param ready how many messages the source has ready
 * @param consumers how many consumers the source has
 * @param window how many messages the move holds at once
 * @param room how many more messages the target takes, when it has a limit
 * @param dropsOldest whether the target drops its oldest message when it is full, which no confirm reports
 * @param bytesRoom how many more bytes of messages such a target takes before it drops
 * @param keepsDeathHistory whether the headers of earlier dead-lettering may go along
 * @param nackReturns whether a message is given back with a nack; otherwise the closing channel gives it back
 * @param account the user the messages are published as, when management says
 * @param impersonates whether that user may publish a message that names another user
 */
record RelayPlan(
        ResourceId source,
        ResourceId target,
        long maximum,
        boolean quorum,
        long ready,
        int consumers,
        int window,
        OptionalLong room,
        boolean dropsOldest,
        OptionalLong bytesRoom,
        boolean keepsDeathHistory,
        boolean nackReturns,
        Optional<String> account,
        boolean impersonates,
        List<BulkNotice> notices) {

    static final String OPERATION = "messages.move";

    private static final int MAX_WINDOW = 200;
    private static final long WINDOW_BYTES = 16L * 1024 * 1024;
    private static final String READY = "messages_ready";
    private static final String BYTES_READY = "message_bytes_ready";
    private static final String MAX_LENGTH = "max-length";
    private static final String MAX_LENGTH_BYTES = "max-length-bytes";
    private static final String OVERFLOW = "overflow";
    private static final String DROP_HEAD = "drop-head";
    private static final String MESSAGE_TTL = "message-ttl";
    private static final String DELIVERY_LIMIT = "delivery-limit";
    private static final String SINGLE_ACTIVE_CONSUMER = "x-single-active-consumer";
    private static final String QUORUM = "quorum";

    private static final String PROMISE =
            "The target confirms every message before it leaves the source. After an interruption some messages may be"
                    + " in both queues.";
    private static final String QUORUM_PROMISE = PROMISE
            + " An interruption also counts as a delivery, and a quorum queue drops or dead-letters a message that was"
            + " delivered more often than its delivery limit allows.";

    /** Reads both queues and the account. Fails {@code NOT_FOUND} when one of the queues does not exist. */
    static RelayPlan read(
            RabbitMqCluster cluster,
            AmqpConnections connections,
            ResourceId source,
            ResourceId target,
            long maximum,
            Deadline deadline) {
        String vhost = source.path().segments().getFirst();
        JsonNode from = RabbitMqMessages.queueInfo(cluster, vhost, source.name(), deadline, OPERATION);
        JsonNode to = RabbitMqMessages.queueInfo(cluster, vhost, target.name(), deadline, OPERATION);
        // The counts of the management API are sampled every few seconds; a passive declare answers with today's.
        AmqpCalls calls = new AmqpCalls(connections, cluster.options().clock());
        var fromNow = calls.queueDeclarePassive(vhost, source.name(), deadline);
        var toNow = calls.queueDeclarePassive(vhost, target.name(), deadline);
        JsonNode account = account(cluster, deadline);

        boolean quorum = QUORUM.equals(from.path("type").asString(""));
        long ready = fromNow.getMessageCount();
        int consumers = fromNow.getConsumerCount();
        boolean dropsOldest = dropsOldest(to);
        OptionalLong length = limit(to, MAX_LENGTH);
        OptionalLong bytes = limit(to, MAX_LENGTH_BYTES);
        // Messages that a consumer gives back count again, and would push others out.
        long taken = toNow.getMessageCount()
                + (dropsOldest
                        ? Math.max(
                                0,
                                to.path("messages").asLong(0) - to.path(READY).asLong(0))
                        : 0);
        OptionalLong room = length.isEmpty() ? length : OptionalLong.of(Math.max(0, length.getAsLong() - taken));
        OptionalLong bytesRoom = bytes.isEmpty()
                ? bytes
                : OptionalLong.of(Math.max(0, bytes.getAsLong() - bytesReady(to, toNow.getMessageCount())));
        boolean deathHistory = cluster.copiedDeathHistoryIsInert();

        List<BulkNotice> notices = new ArrayList<>();
        long wanted = Math.min(maximum, ready);
        sourceNotices(from, quorum, consumers, notices);
        targetNotices(to, wanted, wanted == ready, from.path(BYTES_READY).asLong(0), room, bytesRoom, notices);
        notices.add(new BulkNotice(
                BulkNotice.EXPIRY_RESTARTS,
                false,
                "A message that expires gets its full time again: it starts when the message reaches the target."));
        notices.add(new BulkNotice(BulkNotice.HEADERS_REMOVED, false, removed(deathHistory)));
        return new RelayPlan(
                source,
                target,
                maximum,
                quorum,
                ready,
                consumers,
                window(from),
                room,
                dropsOldest,
                dropsOldest ? bytesRoom : OptionalLong.empty(),
                deathHistory,
                !quorum || cluster.atLeast(4, 4),
                account.path("name").isString()
                        ? Optional.of(account.path("name").asString())
                        : Optional.empty(),
                tags(account.path("tags")).contains("impersonator"),
                List.copyOf(notices));
    }

    /** The plan as the caller of a preview sees it. */
    BulkPreview preview() {
        long messages = Math.min(maximum, ready);
        return new BulkPreview(
                consumers == 0 ? Count.exact(messages) : Count.estimate(messages),
                room.isPresent() ? Optional.of(Count.estimate(room.getAsLong())) : Optional.empty(),
                Guarantee.AT_LEAST_ONCE,
                quorum ? QUORUM_PROMISE : PROMISE,
                notices);
    }

    /** Fails {@code FAILED_PRECONDITION} with the first notice that refuses the move. */
    RelayPlan requireAllowed() {
        for (BulkNotice notice : notices) {
            if (notice.refuses()) {
                throw RabbitMqErrors.precondition(notice.code(), notice.text());
            }
        }
        return this;
    }

    /** The most messages this move takes: never more than fit into a target that would drop its oldest. */
    long limit() {
        return dropsOldest && room.isPresent() ? Math.min(maximum, room.getAsLong()) : maximum;
    }

    /** The bytes an unsampled queue holds are not known, so it counts as full, unless it is empty now. */
    private static long bytesReady(JsonNode queue, long readyNow) {
        return readyNow == 0 ? 0 : queue.path(BYTES_READY).asLong(Long.MAX_VALUE);
    }

    private static void sourceNotices(JsonNode from, boolean quorum, int consumers, List<BulkNotice> notices) {
        if (consumers > 0 && from.path("arguments").path(SINGLE_ACTIVE_CONSUMER).asBoolean(false)) {
            notices.add(new BulkNotice(
                    ErrorReasons.HAS_CONSUMERS,
                    true,
                    "The source gives its messages to one active consumer only, and it has one. Stop its consumers"
                            + " first."));
        } else if (consumers > 0) {
            notices.add(new BulkNotice(
                    BulkNotice.OTHER_CONSUMERS,
                    false,
                    "The source has " + consumers + " consumer" + (consumers == 1 ? "" : "s")
                            + ", which take messages at the same time. What they hold is not moved."));
        }
        if (!quorum) {
            return;
        }
        OptionalLong limit = deliveryLimit(from);
        if (limit.isPresent()) {
            boolean none = limit.getAsLong() == 0;
            notices.add(new BulkNotice(
                    none ? ErrorReasons.PRECONDITION_FAILED : BulkNotice.DELIVERY_LIMIT,
                    none,
                    none
                            ? "The source has a delivery limit of 0: it would drop or dead-letter every message that an"
                                    + " interrupted move gives back. Raise the limit first."
                            : "The source has a delivery limit of " + limit.getAsLong()
                                    + ". Each interrupted move counts as one delivery of the messages it held."));
        }
    }

    private static void targetNotices(
            JsonNode to,
            long wanted,
            boolean everything,
            long sourceBytes,
            OptionalLong room,
            OptionalLong bytesRoom,
            List<BulkNotice> notices) {
        boolean limited = room.isPresent() || bytesRoom.isPresent();
        boolean full = room.isPresent() && room.getAsLong() < wanted
                || bytesRoom.isPresent()
                        && (bytesRoom.getAsLong() == 0 || everything && bytesRoom.getAsLong() < sourceBytes);
        if (limited && dropsOldest(to)) {
            notices.add(
                    full
                            ? new BulkNotice(
                                    ErrorReasons.DESTINATION_FULL,
                                    true,
                                    "The target does not have the room, and when it is full it drops its oldest"
                                            + " messages without saying so.")
                            : new BulkNotice(
                                    BulkNotice.TARGET_LIMIT,
                                    false,
                                    "The target has the room now. When it is full it drops its oldest messages without"
                                            + " saying so, so others that publish to it meanwhile can still push"
                                            + " messages out."));
        } else if (limited && full) {
            notices.add(new BulkNotice(
                    BulkNotice.TARGET_LIMIT,
                    false,
                    "The target does not have the room for all of them. The move stops when the target refuses a"
                            + " message, and the rest stays in the source."));
        }
        OptionalLong ttl = limit(to, MESSAGE_TTL);
        if (ttl.isPresent()) {
            notices.add(new BulkNotice(
                    BulkNotice.TARGET_EXPIRES, false, "The target removes messages after " + ttl.getAsLong() + " ms."));
        }
    }

    private static String removed(boolean deathHistory) {
        String always = "The headers CC and BCC, which would send copies again, and the delivery counts are removed.";
        return deathHistory
                ? always
                : always + " So is the history of earlier dead-lettering (x-death): on this version a copied history"
                        + " can make the broker drop the message when it expires.";
    }

    /** As many messages as make {@link #WINDOW_BYTES}, by the average size in the source. */
    private static int window(JsonNode from) {
        long ready = from.path(READY).asLong(0);
        long average = ready == 0 ? 0 : from.path(BYTES_READY).asLong(0) / ready;
        return average == 0 ? MAX_WINDOW : (int) Math.clamp(WINDOW_BYTES / average, 1, MAX_WINDOW);
    }

    /** Whether {@code queue} drops its oldest message when it is full: the default, and what any setting asking for it gets. */
    private static boolean dropsOldest(JsonNode queue) {
        List<String> set = new ArrayList<>();
        for (JsonNode value : settings(queue, OVERFLOW)) {
            set.add(value.asString(""));
        }
        return set.isEmpty() || set.contains(DROP_HEAD);
    }

    /** The smallest value of a limit, from the queue's arguments and the policies on it. */
    private static OptionalLong limit(JsonNode queue, String key) {
        return settings(queue, key).stream()
                .filter(JsonNode::isNumber)
                .mapToLong(JsonNode::asLong)
                .filter(value -> value >= 0)
                .min();
    }

    /** The delivery limit in force: what the queue reports, or what is set where an older release reports none. */
    private static OptionalLong deliveryLimit(JsonNode queue) {
        JsonNode reported = queue.path("delivery_limit");
        if (reported.isNumber()) {
            return reported.asLong() < 0 ? OptionalLong.empty() : OptionalLong.of(reported.asLong());
        }
        return reported.isString() ? OptionalLong.empty() : limit(queue, DELIVERY_LIMIT);
    }

    private static List<JsonNode> settings(JsonNode queue, String key) {
        List<JsonNode> out = new ArrayList<>();
        for (JsonNode value : List.of(
                queue.path("arguments").path("x-" + key),
                queue.path("effective_policy_definition").path(key))) {
            if (!value.isMissingNode() && !value.isNull()) {
                out.add(value);
            }
        }
        return out;
    }

    /** Whether the sampled numbers of {@code target} are those of now, so that its size in bytes can be relied on. */
    static boolean sampledNow(
            RabbitMqCluster cluster, AmqpConnections connections, ResourceId target, Deadline deadline) {
        String vhost = target.path().segments().getFirst();
        long now = new AmqpCalls(connections, cluster.options().clock())
                .queueDeclarePassive(vhost, target.name(), deadline)
                .getMessageCount();
        return now == 0
                || now
                        == RabbitMqMessages.queueInfo(cluster, vhost, target.name(), deadline, OPERATION)
                                .path(READY)
                                .asLong(-1);
    }

    private static JsonNode account(RabbitMqCluster cluster, Deadline deadline) {
        try {
            return cluster.management()
                    .get("/api/whoami", Map.of(), deadline, OPERATION)
                    .body();
        } catch (BrokerException _) {
            // Unknown: a message that names any user is then not passed on.
            return cluster.mapper().createObjectNode();
        }
    }

    private static Set<String> tags(JsonNode tags) {
        Set<String> out = new HashSet<>();
        if (tags.isArray()) {
            tags.forEach(tag -> out.add(tag.asString()));
        } else if (tags.isString()) {
            for (String tag : tags.asString().split(",")) {
                out.add(tag.trim());
            }
        }
        return out;
    }
}
