package io.github.sudoitir.openbroker.artemis.internal;

import io.github.sudoitir.openbroker.BrokerException;
import io.github.sudoitir.openbroker.Deadline;
import io.github.sudoitir.openbroker.Dispatch;
import io.github.sudoitir.openbroker.ErrorReasons;
import io.github.sudoitir.openbroker.Status;
import io.github.sudoitir.openbroker.artemis.JolokiaRequest;
import io.github.sudoitir.openbroker.artemis.JolokiaResponse;
import io.github.sudoitir.openbroker.messaging.BulkEnd;
import io.github.sudoitir.openbroker.messaging.BulkNotice;
import io.github.sudoitir.openbroker.messaging.BulkOutcome;
import io.github.sudoitir.openbroker.messaging.BulkPreview;
import io.github.sudoitir.openbroker.messaging.Count;
import io.github.sudoitir.openbroker.messaging.Guarantee;
import io.github.sudoitir.openbroker.messaging.MessageRef;
import io.github.sudoitir.openbroker.model.ResourceId;
import io.github.sudoitir.openbroker.model.Shard;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import org.jspecify.annotations.Nullable;
import tools.jackson.databind.JsonNode;

/**
 * The move of the first messages of a queue, up to a maximum, on one node. It lists the messages at the front and moves
 * them by id. The broker's own {@code moveMessages} with a count is not used: up to 2.44 at least it goes past the count
 * when messages are scheduled or paged, and 2.57 takes the scheduled messages it does not move out of the queue until the
 * broker restarts (ADR-0059).
 */
final class FirstMove {

    /** Messages listed and moved in one round. */
    static final int ROUND = ArtemisMessages.BY_ID_BATCH;

    /** Rounds in a row in which the broker moves none of the messages it lists, before the move gives up. */
    private static final int IDLE_ROUNDS = 3;

    private static final String PROMISE = "The broker moves each message in one step, so an interruption leaves it in "
            + "the source or in the target, never in both and never in neither.";

    private static final String DECLINED = "The broker did not move the next messages: others took them, or they are "
            + "paged to disk, where an older Artemis does not find a message by its id. Those follow once the messages "
            + "before them have left the queue.";

    private static final Set<String> LOSES_OR_FAILS = Set.of("DROP", "FAIL");

    private final Cluster cluster;
    private final NodeHandle node;
    private final ResourceId source;
    private final ResourceId target;
    private final String sourceMBean;
    private final String selector;
    private final long maximum;
    private final Deadline deadline;

    FirstMove(
            Cluster cluster,
            NodeHandle node,
            ResourceId source,
            ResourceId target,
            String selector,
            long maximum,
            Deadline deadline) {
        this.cluster = cluster;
        this.node = node;
        this.source = source;
        this.target = target;
        this.sourceMBean = cluster.queueMBean(node, source.name(), deadline);
        this.selector = selector;
        this.maximum = maximum;
        this.deadline = deadline;
    }

    BulkPreview preview() {
        Plan plan = plan();
        long messages = Math.min(maximum, plan.ready());
        return new BulkPreview(
                plan.consumers() == 0 ? Count.exact(messages) : Count.estimate(messages),
                Optional.empty(),
                // The guarantee of a single message; the move as a whole can end part-way.
                Guarantee.TRANSACTED,
                PROMISE,
                plan.notices());
    }

    BulkOutcome run() {
        Plan plan = plan();
        for (BulkNotice notice : plan.notices()) {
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
        long done = 0;
        int idle = 0;
        while (done < maximum) {
            List<Long> ids = List.of();
            Round round;
            try {
                ids = front((int) Math.min(ROUND, maximum - done));
                if (ids.isEmpty()) {
                    return outcome(done, List.of(), "", BulkEnd.SOURCE_EMPTY, Count.exact(0), 0);
                }
                round = move(ids);
            } catch (BrokerException e) {
                if (done == 0) {
                    throw e;
                }
                // Without an answer each message of this round is in one of the two queues, and nobody said which.
                long unknown = e.dispatch() == Dispatch.IN_DOUBT ? ids.size() : 0;
                return outcome(done, List.of(), e.getMessage(), end(e), left(plan, done, unknown), unknown);
            }
            done += round.moved();
            if (round.failure() != null) {
                if (done == 0) {
                    throw round.failure();
                }
                return outcome(
                        done, List.of(), round.failure().getMessage(), end(round.failure()), left(plan, done, 0), 0);
            }
            idle = round.moved() == 0 ? idle + 1 : 0;
            if (idle == IDLE_ROUNDS) {
                return outcome(done, ids, DECLINED, BulkEnd.PARTIAL, left(plan, done, 0), 0);
            }
        }
        return outcome(done, List.of(), "", BulkEnd.COMPLETE, Count.exact(0), 0);
    }

    /** {@code mayRepeat} is false: a move is one transaction of the broker, so a message is in one queue only. */
    private BulkOutcome outcome(long done, List<Long> notDone, String reason, BulkEnd end, Count left, long unknown) {
        List<MessageRef> refs = notDone.stream()
                .map(id -> new MessageRef(source, Shard.node(node.id()), String.valueOf(id)))
                .toList();
        return new BulkOutcome(done, refs, reason, end, left, unknown, false);
    }

    private Count left(Plan plan, long done, long unknown) {
        return Count.estimate(Math.max(0, Math.min(maximum, plan.ready()) - done - unknown));
    }

    /** The ids at the front of the queue, in its order. Scheduled and delivered messages are not among them. */
    private List<Long> front(int size) {
        JolokiaResponse res =
                single(JolokiaRequest.exec(sourceMBean, "browse(int,int,java.lang.String)", 1, size, selector), source);
        List<Long> ids = new ArrayList<>();
        if (res.value() != null) {
            res.value().forEach(row -> ids.add(BrowseRows.num(row, "messageID")));
        }
        return ids;
    }

    private record Round(long moved, @Nullable BrokerException failure) {}

    private Round move(List<Long> ids) {
        List<JolokiaResponse> answers = cluster.jolokia(node)
                .batch(
                        ids.stream()
                                .map(id -> JolokiaRequest.exec(
                                        sourceMBean, "moveMessage(long,java.lang.String)", id, target.name()))
                                .toList(),
                        deadline,
                        Optional.of(source));
        if (answers.size() < ids.size()) {
            throw Errors.badResponse(node.id(), "The broker returned fewer results than operations.", null);
        }
        long moved = 0;
        BrokerException failure = null;
        for (JolokiaResponse answer : answers) {
            if (!answer.ok()) {
                failure = failure == null ? Errors.refusal(node.id(), answer, "moveMessage") : failure;
            } else if (answer.value() != null && answer.value().asBoolean()) {
                moved++;
            }
        }
        return new Round(moved, failure);
    }

    private static BulkEnd end(BrokerException e) {
        return switch (e.status()) {
            case NOT_FOUND ->
                Errors.QUEUE_ABSENT.equals(e.info().metadata().get(Errors.NATIVE_CODE))
                        ? BulkEnd.TARGET_GONE
                        : BulkEnd.SOURCE_GONE;
            case DEADLINE_EXCEEDED -> BulkEnd.DEADLINE;
            case CANCELLED -> BulkEnd.CANCELLED;
            case UNAVAILABLE -> BulkEnd.LINK_LOST;
            default -> BulkEnd.PARTIAL;
        };
    }

    // ---- what the broker says of both queues ---------------------------------

    private record Plan(long ready, long consumers, List<BulkNotice> notices) {}

    private Plan plan() {
        List<BulkNotice> notices = new ArrayList<>();
        JsonNode from =
                attributes(sourceMBean, source, "MessageCount", "ScheduledCount", "DeliveringCount", "ConsumerCount");
        long consumers = from.path("ConsumerCount").asLong();
        if (consumers > 0) {
            notices.add(new BulkNotice(
                    BulkNotice.OTHER_CONSUMERS,
                    false,
                    "The queue has " + consumers + " consumers; what they hold is not moved."));
        }
        if (settings(sourceMBean, source).path("defaultNonDestructive").asBoolean(false)) {
            notices.add(refuses(
                    ErrorReasons.PRECONDITION_FAILED,
                    "The queue keeps its messages when they are taken (default-non-destructive), so a moved message "
                            + "would be in both queues."));
        }
        target(notices);
        return new Plan(ready(from), consumers, notices);
    }

    private long ready(JsonNode queue) {
        if (selector.isEmpty()) {
            return Math.max(
                    0,
                    queue.path("MessageCount").asLong()
                            - queue.path("ScheduledCount").asLong()
                            - queue.path("DeliveringCount").asLong());
        }
        JsonNode matching = single(
                        JolokiaRequest.exec(sourceMBean, "countMessages(java.lang.String)", selector), source)
                .value();
        return matching == null ? 0 : matching.asLong();
    }

    /** In each refused case the broker answers that it moved the message, or keeps it out of reach until a restart. */
    private void target(List<BulkNotice> notices) {
        String mbean = cluster.queueMBean(node, target.name(), deadline);
        JsonNode queue;
        try {
            queue = attributes(
                    mbean, target, "RingSize", "LastValue", "PurgeOnNoConsumers", "Enabled", "ConsumerCount");
        } catch (BrokerException e) {
            if (ErrorReasons.RESOURCE_GONE.equals(e.reason())) {
                cluster.forgetQueue(node, target.name());
            }
            throw e;
        }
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
        JsonNode settings = settings(mbean, target);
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

    private static BulkNotice refuses(String code, String text) {
        return new BulkNotice(code, true, text);
    }

    private JsonNode attributes(String mbean, ResourceId queue, String... names) {
        JsonNode value = single(JolokiaRequest.read(mbean, names), queue).value();
        if (value == null || !value.isObject()) {
            throw Errors.badResponse(node.id(), "The broker did not return the attributes of a queue.", null);
        }
        return value;
    }

    private JsonNode settings(String mbean, ResourceId queue) {
        JsonNode value = single(ArtemisMessages.addressSettings(mbean), queue).valueParsed(cluster.mapper());
        if (value == null || !value.isObject()) {
            throw Errors.badResponse(node.id(), "The broker did not return the address settings of a queue.", null);
        }
        return value;
    }

    private JolokiaResponse single(JolokiaRequest request, ResourceId queue) {
        JolokiaResponse res = cluster.jolokia(node).single(request, deadline, Optional.of(queue));
        if (!res.ok()) {
            throw Errors.refusal(node.id(), res, request.operation() == null ? "read" : request.operation());
        }
        return res;
    }
}
