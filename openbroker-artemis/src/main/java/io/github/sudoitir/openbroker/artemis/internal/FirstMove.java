package io.github.sudoitir.openbroker.artemis.internal;

import io.github.sudoitir.openbroker.BrokerException;
import io.github.sudoitir.openbroker.Deadline;
import io.github.sudoitir.openbroker.Dispatch;
import io.github.sudoitir.openbroker.ErrorReasons;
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
import java.util.HashSet;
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

    static final String PROMISE = "The broker moves each message in one step, so an interruption leaves it in "
            + "the source or in the target, never in both and never in neither.";

    private static final String DECLINED = "The broker did not move the next messages: others took them, or they are "
            + "paged to disk, where an older Artemis does not find a message by its id. Those follow once the messages "
            + "before them have left the queue.";

    private static final String KEPT = "The queue still holds messages that the broker answered it had moved: it is a "
            + "non-destructive queue, so they are in both queues.";

    private final Cluster cluster;
    private final NodeHandle node;
    private final ResourceId source;
    private final ResourceId target;
    private final String sourceMBean;
    private final String selector;
    private final long maximum;
    private final Deadline deadline;
    private final TargetCheck targets;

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
        this.targets = new TargetCheck(cluster, node, deadline);
    }

    BulkPreview preview() {
        Plan plan = plan();
        Count messages =
                switch (selector.isEmpty() ? Count.exact(plan.ready()) : targets.count(sourceMBean, source, selector)) {
                    case Count.Exact(long value) when plan.consumers() == 0 -> Count.exact(Math.min(maximum, value));
                    case Count.Exact(long value) -> Count.estimate(Math.min(maximum, value));
                    case Count other -> other;
                };
        return new BulkPreview(
                messages,
                Optional.empty(),
                // The guarantee of a single message; the move as a whole can end part-way.
                Guarantee.TRANSACTED,
                PROMISE,
                plan.notices());
    }

    BulkOutcome run() {
        Plan plan = plan();
        targets.require(plan.notices());
        long done = 0;
        int idle = 0;
        Set<Long> movedBefore = Set.of();
        while (done < maximum) {
            List<Long> ids = List.of();
            Round round;
            try {
                ids = front((int) Math.min(ROUND, maximum - done));
                if (ids.isEmpty()) {
                    return outcome(done, List.of(), "", BulkEnd.SOURCE_EMPTY, Count.exact(0), 0);
                }
                if (ids.stream().anyMatch(movedBefore::contains)) {
                    return outcome(done, List.of(), KEPT, BulkEnd.PARTIAL, left(plan, done, 0), 0, true);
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
            done += round.moved().size();
            movedBefore = round.moved();
            if (round.failure() != null) {
                if (done == 0) {
                    throw round.failure();
                }
                return outcome(
                        done, List.of(), round.failure().getMessage(), end(round.failure()), left(plan, done, 0), 0);
            }
            idle = round.moved().isEmpty() ? idle + 1 : 0;
            if (idle == IDLE_ROUNDS) {
                return outcome(done, ids, DECLINED, BulkEnd.PARTIAL, left(plan, done, 0), 0);
            }
        }
        return outcome(done, List.of(), "", BulkEnd.COMPLETE, Count.exact(0), 0);
    }

    /**
     * {@code mayRepeat} is false: a move is one transaction of the broker, so a message is in one queue only. The one
     * exception the driver cannot see is a queue that is non-destructive by its own configuration (ADR-0059).
     */
    private BulkOutcome outcome(long done, List<Long> notDone, String reason, BulkEnd end, Count left, long unknown) {
        return outcome(done, notDone, reason, end, left, unknown, false);
    }

    private BulkOutcome outcome(
            long done, List<Long> notDone, String reason, BulkEnd end, Count left, long unknown, boolean mayRepeat) {
        List<MessageRef> refs = notDone.stream()
                .map(id -> new MessageRef(source, Shard.node(node.id()), String.valueOf(id)))
                .toList();
        return new BulkOutcome(done, refs, reason, end, left, unknown, mayRepeat);
    }

    /** A count with a filter reads the whole queue, so it is asked for only when the move ends early. */
    private Count left(Plan plan, long done, long unknown) {
        if (selector.isEmpty()) {
            return Count.estimate(Math.max(0, Math.min(maximum, plan.ready()) - done - unknown));
        }
        try {
            return targets.count(sourceMBean, source, selector) instanceof Count.Exact(long matching)
                    ? Count.estimate(Math.max(0, Math.min(maximum - done - unknown, matching)))
                    : Count.unavailable("The broker does not say how many messages still match.");
        } catch (BrokerException e) {
            return Count.unavailable("The broker did not say how many messages still match: " + e.getMessage());
        }
    }

    /** The ids at the front of the queue, in its order. Scheduled and delivered messages are not among them. */
    private List<Long> front(int size) {
        JolokiaResponse res = targets.single(
                JolokiaRequest.exec(sourceMBean, "browse(int,int,java.lang.String)", 1, size, selector), source);
        List<Long> ids = new ArrayList<>();
        if (res.value() != null) {
            res.value().forEach(row -> ids.add(BrowseRows.num(row, "messageID")));
        }
        return ids;
    }

    private record Round(Set<Long> moved, @Nullable BrokerException failure) {}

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
        Set<Long> moved = new HashSet<>();
        BrokerException failure = null;
        for (int i = 0; i < ids.size(); i++) {
            JolokiaResponse answer = answers.get(i);
            if (!answer.ok()) {
                failure = failure == null ? Errors.refusal(node.id(), answer, "moveMessage") : failure;
            } else if (answer.value() != null && answer.value().asBoolean()) {
                moved.add(ids.get(i));
            }
        }
        return new Round(moved, failure);
    }

    static BulkEnd end(BrokerException e) {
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

    /** @param ready how many messages the queue has ready, whatever the filter */
    private record Plan(long ready, long consumers, List<BulkNotice> notices) {}

    private Plan plan() {
        List<BulkNotice> notices = new ArrayList<>();
        JsonNode from = targets.attributes(
                sourceMBean, source, "MessageCount", "ScheduledCount", "DeliveringCount", "ConsumerCount");
        long consumers = from.path("ConsumerCount").asLong();
        if (consumers > 0) {
            notices.add(new BulkNotice(
                    BulkNotice.OTHER_CONSUMERS,
                    false,
                    "The queue has " + consumers + " consumers; what they hold is not moved."));
        }
        if (targets.settings(sourceMBean, source).path("defaultNonDestructive").asBoolean(false)) {
            notices.add(TargetCheck.refuses(
                    ErrorReasons.PRECONDITION_FAILED,
                    "The queue keeps its messages when they are taken (default-non-destructive), so a moved message "
                            + "would be in both queues."));
        }
        notices.addAll(targets.queue(target));
        return new Plan(ready(from), consumers, notices);
    }

    private static long ready(JsonNode queue) {
        return Math.max(
                0,
                queue.path("MessageCount").asLong()
                        - queue.path("ScheduledCount").asLong()
                        - queue.path("DeliveringCount").asLong());
    }
}
