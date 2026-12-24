package io.github.sudoitir.openbroker.rabbitmq.messaging;

import com.rabbitmq.client.AMQP;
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
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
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
 * @param bytesRoom how many more bytes of messages the target takes, when it has a limit in bytes and it is known
 * @param returnLimit how many earlier deliveries a message may have so that giving it back does not lose it, when that
 *     counts as a delivery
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
        OptionalLong bytesRoom,
        OptionalLong returnLimit,
        boolean keepsDeathHistory,
        boolean nackReturns,
        Optional<String> account,
        boolean impersonates,
        List<BulkNotice> notices) {

    static final String OPERATION = "messages.move";

    private static final int MAX_WINDOW = 200;
    private static final long WINDOW_BYTES = 16L * 1024 * 1024;
    private static final String READY = "messages_ready";
    private static final String UNACKNOWLEDGED = "messages_unacknowledged";
    private static final String BYTES_READY = "message_bytes_ready";
    private static final String BYTES_UNACKNOWLEDGED = "message_bytes_unacknowledged";
    private static final String MAX_LENGTH = "max-length";
    private static final String MAX_LENGTH_BYTES = "max-length-bytes";
    /** Two sampling periods: what a quorum queue's consumers held when the call began is in a sample from then on. */
    private static final Duration SAMPLED = Duration.ofSeconds(11);
    /** How long a move and its preview wait for a queue to have a leader. */
    private static final Duration LEADER = Duration.ofSeconds(10);
    /** How long one look at the target waits for a leader that is slow. */
    private static final Duration ANSWER = Duration.ofSeconds(1);
    /** What a quorum queue may count for a message beside its body, at the least. */
    private static final int OVERHEAD = 200;

    private static final String PROMISE =
            "The target confirms every message before it leaves the source. After an interruption some messages may be"
                    + " in both queues. A policy that changes while it runs is not seen.";
    private static final String QUORUM_PROMISE = PROMISE
            + " An interruption also counts as a delivery, and a quorum queue drops or dead-letters a message that was"
            + " delivered more often than its delivery limit allows.";

    /**
     * Reads both queues and the account. Fails {@code NOT_FOUND} when one of the queues does not exist.
     *
     * @param sampled whether the target's sampled figures are known to be from now
     */
    static RelayPlan read(
            RabbitMqCluster cluster,
            AmqpConnections connections,
            ResourceId source,
            ResourceId target,
            long maximum,
            boolean sampled,
            Deadline deadline) {
        String vhost = source.path().segments().getFirst();
        QueueSettings from = QueueSettings.read(cluster, source, deadline, OPERATION);
        QueueSettings to = QueueSettings.read(cluster, target, deadline, OPERATION);
        JsonNode fromSample = RabbitMqMessages.queueInfo(cluster, vhost, source.name(), deadline, OPERATION);
        JsonNode toSample = RabbitMqMessages.queueInfo(cluster, vhost, target.name(), deadline, OPERATION);
        // The counts of the management API are sampled every few seconds; a passive declare answers with today's.
        var fromNow = counts(cluster, connections, source, from.quorum(), LEADER, deadline)
                .orElseThrow(() -> silent("source"));
        var toNow = counts(cluster, connections, target, to.quorum(), LEADER, deadline)
                .orElseThrow(() -> silent("target"));
        JsonNode account = account(cluster, deadline);

        long ready = fromNow.getMessageCount();
        int consumers = fromNow.getConsumerCount();
        boolean dropsOldest = to.dropsOldest();
        OptionalLong deliveryLimit = from.quorum() ? from.deliveryLimit(cluster) : OptionalLong.empty();
        // Messages that a consumer gives back count again and would push others out, and a quorum queue counts them all
        // along.
        boolean unsampled = to.quorum() && !toSample.path(UNACKNOWLEDGED).isNumber();
        long taken = dropsOldest && to.quorum()
                ? Math.max(toNow.getMessageCount(), toSample.path(READY).asLong(0))
                : toNow.getMessageCount();
        if (dropsOldest || to.quorum()) {
            taken += to.unacknowledged().orElse(toSample.path(UNACKNOWLEDGED).asLong(0));
        }
        OptionalLong room = left(to.smallest(MAX_LENGTH), taken);
        // A target that refuses keeps its own limit, so its room in bytes counts only when it is known.
        OptionalLong bytesRoom = dropsOldest || sampled
                ? left(to.smallest(MAX_LENGTH_BYTES), bytes(toSample, empty(to, toNow, toSample)))
                : OptionalLong.empty();

        long wanted = Math.min(maximum, ready);
        long sourceBytes = fromSample.path(BYTES_READY).asLong(0);
        long sampledReady = fromSample.path(READY).asLong(0);
        long average = sampledReady == 0 ? 0 : sourceBytes / sampledReady;
        boolean none = room.isPresent() && room.getAsLong() == 0
                || bytesRoom.isPresent() && bytesRoom.getAsLong() < average + (to.quorum() ? OVERHEAD : 1);
        boolean less = none
                || room.isPresent() && room.getAsLong() < wanted
                || bytesRoom.isPresent() && wanted == ready && bytesRoom.getAsLong() < sourceBytes;

        boolean deathHistory = cluster.copiedDeathHistoryIsInert();
        boolean nackReturns = !from.quorum() || cluster.atLeast(4, 4);
        RelayChecks checks = new RelayChecks();
        checks.either("source", source, from);
        checks.either("target", target, to);
        checks.source(from, deliveryLimit, consumers);
        checks.target(to, deadline.remaining(cluster.options().clock()));
        checks.room(to, none, less);
        if (dropsOldest && unsampled && (room.isPresent() || bytesRoom.isPresent())) {
            checks.unsampled();
        }
        checks.safety(from, to);
        checks.note(
                BulkNotice.EXPIRY_RESTARTS,
                "A message that expires gets its full time again: it starts when the message reaches the target.");
        checks.note(BulkNotice.HEADERS_REMOVED, removed(deathHistory));
        return new RelayPlan(
                source,
                target,
                maximum,
                from.quorum(),
                ready,
                consumers,
                window(average, bytesRoom),
                room,
                bytesRoom,
                nackReturns ? OptionalLong.empty() : deliveryLimit,
                deathHistory,
                nackReturns,
                account.path("name").isString()
                        ? Optional.of(account.path("name").asString())
                        : Optional.empty(),
                tags(account.path("tags")).contains("impersonator"),
                checks.notices());
    }

    private static Optional<AMQP.Queue.DeclareOk> counts(
            RabbitMqCluster cluster,
            AmqpConnections connections,
            ResourceId queue,
            boolean quorum,
            Duration patience,
            Deadline deadline) {
        Clock clock = cluster.options().clock();
        Deadline longest = Deadline.after(patience, clock);
        Deadline until = longest.at().isBefore(deadline.at()) ? longest : deadline;
        AmqpCalls calls = new AmqpCalls(connections, clock);
        String vhost = queue.path().segments().getFirst();
        return QueueCounts.<BrokerException>proven(
                quorum,
                () -> calls.queueDeclarePassive(vhost, queue.name(), deadline),
                () -> {
                    calls.exchangeDeclarePassive(vhost, "amq.direct", deadline);
                    return true;
                },
                QueueLeader.of(cluster, queue, until, OPERATION),
                until,
                clock);
    }

    /** A queue that nobody leads says that it is empty, so nothing can be decided from what it says. */
    private static BrokerException silent(String role) {
        return RabbitMqErrors.precondition(
                ErrorReasons.PRECONDITION_FAILED,
                "It cannot be told how many messages the " + role + " holds: no leader of the queue answers, or this"
                        + " account may not see who leads it. Try again when a majority of its members is up.");
    }

    private static OptionalLong left(OptionalLong limit, long taken) {
        return limit.isEmpty() ? limit : OptionalLong.of(Math.max(0, limit.getAsLong() - taken));
    }

    /**
     * Whether nothing is in {@code queue}: nothing is ready, and nobody holds a message. Who took one from a quorum queue
     * without being a consumer is only in the sample, so there has to be one, and it has to agree.
     */
    private static boolean empty(QueueSettings queue, AMQP.Queue.DeclareOk now, JsonNode sample) {
        return now.getMessageCount() == 0
                && (!queue.quorum()
                        || sample.path(READY).asLong(-1) == 0
                                && sample.path(UNACKNOWLEDGED).asLong(-1) == 0)
                && (queue.unacknowledged().isPresent()
                        ? queue.unacknowledged().getAsLong() == 0
                        : now.getConsumerCount() == 0);
    }

    /** The bytes in a queue, held ones included. What an unsampled queue has is not known, so it counts as full. */
    private static long bytes(JsonNode sample, boolean empty) {
        if (empty) {
            return 0;
        }
        return sample.path(BYTES_READY).isNumber()
                ? sample.path(BYTES_READY).asLong()
                        + sample.path(BYTES_UNACKNOWLEDGED).asLong(0)
                : Long.MAX_VALUE;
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

    /** The most messages this move takes: no more than fit, so that none is taken only to be given back. */
    long limit() {
        return room.isPresent() ? Math.min(maximum, room.getAsLong()) : maximum;
    }

    private static String removed(boolean deathHistory) {
        String always = "The headers CC and BCC, which would send copies again, and the delivery counts are removed.";
        return deathHistory
                ? always
                : always + " So is the history of earlier dead-lettering (x-death): on this version a copied history"
                        + " can make the broker drop the message when it expires.";
    }

    /** As many messages as make {@link #WINDOW_BYTES}, or the room there is, by the average size in the source. */
    private static int window(long average, OptionalLong bytesRoom) {
        return average == 0
                ? MAX_WINDOW
                : (int) Math.clamp(Math.min(WINDOW_BYTES, bytesRoom.orElse(WINDOW_BYTES)) / average, 1, MAX_WINDOW);
    }

    /**
     * Whether the sampled numbers of {@code target} are those of now, so that its size in bytes and what its consumers
     * hold can be relied on. A quorum queue says what its consumers hold only in a sample, so with consumers it takes
     * until {@code since} is long enough ago.
     */
    static boolean sampledNow(
            RabbitMqCluster cluster, AmqpConnections connections, ResourceId target, Instant since, Deadline deadline) {
        String vhost = target.path().segments().getFirst();
        QueueSettings queue = QueueSettings.read(cluster, target, deadline, OPERATION);
        Clock clock = cluster.options().clock();
        var answer = counts(cluster, connections, target, queue.quorum(), ANSWER, deadline);
        if (answer.isEmpty()) {
            return false;
        }
        var now = answer.get();
        JsonNode sample = RabbitMqMessages.queueInfo(cluster, vhost, target.name(), deadline, OPERATION);
        if (empty(queue, now, sample)) {
            return true;
        }
        boolean held = queue.unacknowledged().isPresent()
                ? sample.path(UNACKNOWLEDGED).asLong(-1)
                        == queue.unacknowledged().getAsLong()
                : now.getConsumerCount() == 0 && sample.path(UNACKNOWLEDGED).isNumber()
                        || Duration.between(since, clock.instant()).compareTo(SAMPLED) >= 0;
        return held && sample.path(READY).asLong(-1) == now.getMessageCount();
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
