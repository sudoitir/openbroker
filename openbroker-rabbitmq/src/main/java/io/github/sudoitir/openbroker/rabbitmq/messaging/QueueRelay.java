package io.github.sudoitir.openbroker.rabbitmq.messaging;

import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.DefaultConsumer;
import com.rabbitmq.client.Envelope;
import com.rabbitmq.client.GetResponse;
import com.rabbitmq.client.ShutdownSignalException;
import io.github.sudoitir.openbroker.BrokerException;
import io.github.sudoitir.openbroker.Deadline;
import io.github.sudoitir.openbroker.Status;
import io.github.sudoitir.openbroker.messaging.BulkEnd;
import io.github.sudoitir.openbroker.messaging.BulkOutcome;
import io.github.sudoitir.openbroker.messaging.Count;
import io.github.sudoitir.openbroker.rabbitmq.admin.RabbitMqErrors;
import io.github.sudoitir.openbroker.rabbitmq.amqp.AmqpCalls;
import io.github.sudoitir.openbroker.rabbitmq.amqp.AmqpConnections;
import io.github.sudoitir.openbroker.rabbitmq.amqp.MessageCodec;
import java.io.IOException;
import java.time.Clock;
import java.time.Duration;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.TreeMap;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.jspecify.annotations.Nullable;

/**
 * One move of messages from a queue to another: it consumes from the source, publishes each message unchanged to the
 * target in confirm mode with the mandatory flag, and acknowledges it only after the target's confirm. So a message is
 * in the source, in the target or, after an interruption, in both, and never in neither.
 *
 * <p>What the class keeps to:
 *
 * <ul>
 *   <li><b>The bound.</b> The broker gives a consumer as many messages as it has acknowledged plus its prefetch, so
 *       {@link #acknowledgeConfirmed} holds an acknowledgement back that would bring more than the limit.
 *   <li><b>A publish has the number of its delivery.</b> Both count from 1 on this channel, and each delivery is
 *       published once and in order; from the first message that is not published, none is.
 *   <li><b>The last acknowledgement.</b> A quorum queue's channel drops acknowledgements it has not passed on when it
 *       closes, and those messages come back. An acknowledgement is known to be done when a later call on the channel
 *       that the queue answers in order has returned: for a classic queue a passive declare, for a quorum queue a
 *       {@code basic.get}, which would take a message, so it is asked only when the source is thought to be empty.
 *       Without that answer the outcome says that messages may be repeated.
 * </ul>
 *
 * <p>The work runs on a thread of its own, so a write that the broker does not read (it stops reading from publishers
 * when it is short of memory or disk) cannot hold the caller past the deadline.
 */
final class QueueRelay {

    private static final int NO_ROUTE = 312;
    private static final String INTERNAL_ERROR = "541";
    private static final Duration IDLE = Duration.ofMillis(100);
    /** How long a move that is stopping waits for a confirm when none arrives. */
    private static final Duration LAST_CONFIRMS = Duration.ofSeconds(10);

    private static final String SILENT = "The source did not answer in time.";

    /** How long the source may take to answer. */
    private static final Duration ANSWER = Duration.ofSeconds(1);

    /** How long nothing may be heard of publishes on their way before it is asked whether the target is still there. */
    private static final Duration SILENCE = Duration.ofSeconds(1);

    /** How long a queue that is being deleted can still be seen. */
    private static final Duration DELETED = Duration.ofSeconds(3);

    /** How long a cancelled call waits for the move to settle. */
    private static final Duration CANCEL = Duration.ofSeconds(15);

    private static final Duration LONGEST_RESERVE = Duration.ofSeconds(5);
    /** Acknowledgements sent in a row before the queue is asked something, so that none waits in the channel. */
    private static final int ACKS_IN_A_ROW = 16;

    /** The broker says the same of a deleted queue and of one whose node is down, which comes back with its messages. */
    private static final String GONE = "The source was deleted, or its node is down.";

    private static final Count SOURCE_GONE = Count.unavailable(GONE);
    private static final String TARGET_GONE = "The target was deleted, or its node is down.";
    private static final String TARGET_DELETED = "The target was deleted.";
    private static final String TARGET_DOWN =
            "The target exists and cannot be reached: its node is down, or it has stopped.";

    private static final String NO_ROOM = "The target has no room for more than this.";
    private static final int FIRST_WINDOW = 20;
    private static final long WINDOW_BYTES = 16L * 1024 * 1024;

    private static final long HEADER_GUESS = 100;
    /** Headers a broker can be configured to add to every message it takes: its own name and the time. */
    private static final int ADDED_HEADERS = 2;

    private static final String DEATH = "x-death";
    private static final String FIRST_DEATH = "x-first-death-";
    private static final String LAST_DEATH = "x-last-death-";
    private static final List<String> NEVER_COPIED = List.of("CC", "BCC", "x-delivery-count", "x-acquired-count");

    private sealed interface Event {
        record Delivered(long tag, AMQP.BasicProperties properties, byte[] body) implements Event {}

        record Confirmed(long number, boolean multiple, boolean taken) implements Event {}

        record Returned(int code, byte[] body) implements Event {}

        /** No more deliveries: {@code byBroker} when the queue went away, else the answer to our cancel. */
        record ConsumerEnded(boolean byBroker) implements Event {}

        record Lost(ShutdownSignalException signal) implements Event {}
    }

    private enum State {
        /** Not published. */
        KEPT,
        /** Published, not confirmed yet. */
        SENT,
        CONFIRMED,
        REFUSED
    }

    /** A message in hand: delivered and not acknowledged. */
    private static final class Held {
        private final int length;
        private final int hash;
        private State state = State.KEPT;

        /** How often it was delivered before. */
        private final long earlier;

        Held(byte[] body, long earlier) {
            this.length = body.length;
            this.hash = Arrays.hashCode(body);
            this.earlier = earlier;
        }

        boolean is(byte[] body) {
            return body.length == length && Arrays.hashCode(body) == hash;
        }
    }

    private final AmqpConnections connections;
    private final RelayPlan plan;
    private final QueueLeader.Question leader;
    private final Deadline deadline;
    private final Clock clock;
    private final Duration reserve;
    private final long limit;
    private final String queue;
    private final BlockingQueue<Event> events = new LinkedBlockingQueue<>();
    private final NavigableMap<Long, Held> held = new TreeMap<>();

    /** Set by the caller's thread: stop and settle. */
    private volatile boolean cancelled;
    /** Set by the caller's thread when it no longer waits: publish and acknowledge nothing more. */
    private volatile boolean abandoned;

    private volatile long delivered;
    private volatile long acknowledged;

    private @Nullable Channel channel;
    private @Nullable String consumer;
    private boolean consumerEnded = true;
    private int prefetch;
    /** The longest body received so far, which bounds the next window. */
    private long largest;

    private long outstanding;
    /** When the last event arrived. */
    private long heard = System.nanoTime();
    /**
     * Whether the channel answers nothing any more. The broker's channel registers with a quorum queue before it publishes
     * to it, and when it does so while the queue is deleted, it can wait for more than a minute; a call on it would too.
     */
    private boolean silent;

    private long bytesLeft;
    /** The number of the first message the broker returned, and how many it returned. */
    private long firstReturned = Long.MAX_VALUE;

    private long returned;
    private @Nullable BulkEnd end;
    private String reason = "";
    private @Nullable BrokerException failure;

    /** @param leader who leads the source, when it is a quorum queue */
    QueueRelay(
            AmqpConnections connections, RelayPlan plan, QueueLeader.Question leader, Deadline deadline, Clock clock) {
        this.connections = connections;
        this.plan = plan;
        this.leader = leader;
        this.deadline = deadline;
        this.clock = clock;
        Duration quarter = deadline.remaining(clock).dividedBy(4);
        this.reserve = quarter.compareTo(LONGEST_RESERVE) < 0 ? quarter : LONGEST_RESERVE;
        this.limit = plan.limit();
        this.queue = plan.source().name();
        this.bytesLeft = plan.bytesRoom().orElse(Long.MAX_VALUE);
    }

    /**
     * Moves until the limit, the end of the source, a refusal or the deadline. An interrupt of the calling thread stops
     * it and settles what is in hand; the flag stays set. Fails only when it moved nothing and nothing is in doubt.
     */
    BulkOutcome run() {
        if (plan.ready() == 0) {
            return new BulkOutcome(0, List.of(), "", BulkEnd.SOURCE_EMPTY, Count.exact(0), 0, false);
        }
        CompletableFuture<BulkOutcome> result = new CompletableFuture<>();
        Thread.ofPlatform().daemon().name("openbroker-rabbitmq-move").start(() -> {
            try {
                result.complete(work());
            } catch (RuntimeException | Error e) {
                result.completeExceptionally(e);
            }
            if (silent) {
                close();
            }
        });
        boolean interrupted = false;
        Deadline until = deadline;
        try {
            while (true) {
                try {
                    return result.get(until.remaining(clock).toMillis(), TimeUnit.MILLISECONDS);
                } catch (InterruptedException _) {
                    interrupted = true;
                    cancelled = true;
                    Deadline settled = Deadline.after(CANCEL, clock);
                    until = settled.at().isBefore(until.at()) ? settled : until;
                } catch (TimeoutException _) {
                    return abandon(interrupted ? BulkEnd.CANCELLED : BulkEnd.DEADLINE);
                } catch (ExecutionException e) {
                    throw LinkEnv.failure(e.getCause(), Optional.of(plan.source()));
                }
            }
        } finally {
            if (interrupted) {
                Thread.currentThread().interrupt();
            }
        }
    }

    /** Stops waiting for a broker that does not answer: what is in hand cannot be placed. */
    private BulkOutcome abandon(BulkEnd why) {
        abandoned = true;
        long done = acknowledged;
        long unknown = Math.max(0, delivered - done);
        String text = "The broker did not answer in time.";
        return new BulkOutcome(done, List.of(), text, why, Count.unavailable(text), unknown, done + unknown > 0);
    }

    private BulkOutcome work() {
        BulkOutcome outcome;
        try {
            open();
            outcome = move();
        } catch (IOException | ShutdownSignalException e) {
            outcome = lost(e);
        } catch (InterruptedException e) {
            // Nobody interrupts this thread; a stop is asked for with a flag.
            Thread.currentThread().interrupt();
            outcome = lost(e);
        } finally {
            if (!silent) {
                close();
            }
        }
        BrokerException cause = failure;
        if (cause != null && outcome.done() == 0 && outcome.unknown() == 0) {
            throw cause;
        }
        return outcome;
    }

    private void open() throws IOException {
        Channel opened = connections
                .connection(plan.source().path().segments().getFirst(), deadline)
                .createChannel();
        if (opened == null) {
            throw new IOException("RabbitMQ gave no channel: the connection's limit is reached.");
        }
        channel = opened;
        opened.addShutdownListener(signal -> events.add(new Event.Lost(signal)));
        opened.addConfirmListener(
                (number, multiple) -> events.add(new Event.Confirmed(number, multiple, true)),
                (number, multiple) -> events.add(new Event.Confirmed(number, multiple, false)));
        opened.addReturnListener(back -> events.add(new Event.Returned(back.getReplyCode(), back.getBody())));
        opened.confirmSelect();
    }

    private Channel channel() {
        Channel open = channel;
        if (open == null) {
            throw new IllegalStateException("The move has no channel");
        }
        return open;
    }

    private BulkOutcome move() throws IOException, InterruptedException {
        while (true) {
            consume();
            boolean drained = false;
            while (end == null && delivered < limit && !drained && !resizes()) {
                drained = drained();
                checkTime();
            }
            if (end == null) {
                // First, because a call would wait with a channel that is silent.
                awaitPublished();
            }
            if (end == null) {
                cancel();
                awaitConfirms(null);
            }
            if (end != null) {
                return stop();
            }
            acknowledgeAll();
            if (delivered == limit) {
                return finished();
            }
            if (!drained) {
                continue;
            }
            // Every acknowledgement is ahead of this call in the queue, so its answer is also theirs.
            GetResponse next = channel().basicGet(queue, false);
            if (next == null) {
                return outcome(BulkEnd.SOURCE_EMPTY, Count.exact(0), 0, false);
            }
            handle(new Event.Delivered(next.getEnvelope().getDeliveryTag(), next.getProps(), next.getBody()));
            awaitConfirms(null);
            if (end != null) {
                return stop();
            }
            acknowledgeAll();
            if (delivered == limit) {
                return finished();
            }
        }
    }

    /** How many messages to hold: a few until their size is known, then as many as the largest so far allows. */
    private int window() {
        return largest == 0 && delivered == 0
                ? Math.min(FIRST_WINDOW, plan.window())
                : (int) Math.clamp(WINDOW_BYTES / Math.max(1, largest), 1, plan.window());
    }

    /** Whether the consumer has to be replaced by one that holds clearly more, or fewer, messages. */
    private boolean resizes() {
        long wanted = Math.min(window(), limit - delivered);
        return delivered > 0 && (window() < prefetch || delivered >= prefetch && wanted >= 2L * prefetch);
    }

    /** Handles the next event; true when none came, all is confirmed and the source has nothing ready. */
    private boolean drained() throws IOException, InterruptedException {
        Event event = next();
        if (event != null) {
            handle(event);
            acknowledgeConfirmed(Math.max(1, prefetch / 2));
            return false;
        }
        if (outstanding > 0) {
            return false;
        }
        acknowledgeConfirmed(1);
        // A quorum queue without a leader says so too; the caller then takes a message, and only a leader can say
        // "none".
        OptionalLong ready = saysReady();
        return ready.isPresent() && ready.getAsLong() == 0;
    }

    private void checkTime() {
        if (end == null && cancelled) {
            end(BulkEnd.CANCELLED, "The move was cancelled.");
        } else if (end == null && deadline.remaining(clock).compareTo(reserve) <= 0) {
            end(BulkEnd.DEADLINE, "The time of the call was used up.");
        }
    }

    /** Everything up to the limit is moved: says what is left, and whether the last acknowledgements are known. */
    private BulkOutcome finished() throws IOException {
        OptionalLong answer = ready();
        long ready = answer.orElse(-1);
        boolean known = !plan.quorum();
        if (!known && ready == 0 && plan.consumers() == 0) {
            GetResponse next = channel().basicGet(queue, false);
            known = next == null;
            if (next != null) {
                // It arrived just now, so giving it back is its first delivery.
                channel().basicNack(next.getEnvelope().getDeliveryTag(), false, true);
                ready = 1;
            }
        }
        if (delivered == plan.maximum()) {
            return outcome(BulkEnd.COMPLETE, Count.exact(0), 0, !known);
        }
        if (ready == 0) {
            return outcome(BulkEnd.SOURCE_EMPTY, Count.exact(0), 0, !known);
        }
        reason = NO_ROOM;
        return outcome(BulkEnd.TARGET_REFUSED, answer.isPresent() ? left(ready) : Count.unavailable(SILENT), 0, !known);
    }

    // ---- the source ----------------------------------------------------------------------------

    private void consume() throws IOException {
        prefetch = (int) Math.min(window(), limit - delivered);
        consumerEnded = false;
        channel().basicQos(prefetch);
        consumer = channel().basicConsume(queue, false, new DefaultConsumer(channel()) {
            @Override
            public void handleDelivery(String tag, Envelope envelope, AMQP.BasicProperties properties, byte[] body) {
                events.add(new Event.Delivered(envelope.getDeliveryTag(), properties, body));
            }

            @Override
            public void handleCancelOk(String tag) {
                events.add(new Event.ConsumerEnded(false));
            }

            @Override
            public void handleCancel(String tag) {
                events.add(new Event.ConsumerEnded(true));
            }
        });
    }

    private void cancel() throws IOException {
        String tag = consumer;
        if (tag != null && !consumerEnded) {
            consumer = null;
            channel().basicCancel(tag);
        }
    }

    /** The messages that are ready in the source, or empty when that is not proven in time. */
    private OptionalLong ready() throws IOException {
        Channel open = channel();
        return count(QueueCounts.<IOException>proven(
                plan.quorum(),
                () -> open.queueDeclarePassive(queue),
                () -> open.exchangeDeclarePassive("amq.direct"),
                leader,
                Deadline.after(ANSWER, clock),
                clock));
    }

    /** What the source says is ready, which can be 0 when nobody leads it. */
    private OptionalLong saysReady() throws IOException {
        Channel open = channel();
        return count(QueueCounts.<IOException>unproven(
                plan.quorum(),
                () -> open.queueDeclarePassive(queue),
                () -> open.exchangeDeclarePassive("amq.direct"),
                Deadline.after(ANSWER, clock),
                clock));
    }

    private static OptionalLong count(Optional<AMQP.Queue.DeclareOk> answer) {
        return answer.isPresent() ? OptionalLong.of(answer.get().getMessageCount()) : OptionalLong.empty();
    }

    /**
     * The messages in the source and in hand. What a quorum queue had on the way to a consumer that is cancelled comes
     * back a moment later and is in neither until then. Without other consumers nothing else is missing, and it is one
     * window at the most.
     */
    private OptionalLong there() throws IOException {
        OptionalLong ready = ready();
        if (ready.isEmpty()) {
            return ready;
        }
        long seen = ready.getAsLong() + held.size();
        long expected = plan.quorum() && plan.consumers() == 0 ? plan.ready() - acknowledged : 0;
        return OptionalLong.of(Math.max(seen, Math.min(expected, seen + prefetch)));
    }

    /**
     * Acknowledges what is confirmed without a gap, when it is at least {@code least} messages or all that may be. One
     * frame covers them all: a channel holds acknowledgements back when it has many frames on the way.
     */
    private void acknowledgeConfirmed(int least) throws IOException {
        long confirmed = acknowledged;
        for (Map.Entry<Long, Held> entry : held.entrySet()) {
            if (entry.getValue().state != State.CONFIRMED) {
                break;
            }
            confirmed = entry.getKey();
        }
        long highest = limit - prefetch;
        long upTo = Math.min(confirmed, highest);
        if (upTo > acknowledged && (upTo - acknowledged >= least || upTo == highest)) {
            settle(upTo);
        }
    }

    /** Acknowledges everything delivered. Only when all of it is confirmed and no consumer would be given more. */
    private void acknowledgeAll() throws IOException {
        if (delivered > acknowledged) {
            settle(delivered);
        }
    }

    private void settle(long upTo) throws IOException {
        acknowledge(upTo, true);
        acknowledged = upTo;
    }

    private void acknowledge(long tag, boolean allBefore) throws IOException {
        if (abandoned) {
            throw new IOException("The caller no longer waits.");
        }
        channel().basicAck(tag, allBefore);
        if (allBefore) {
            held.headMap(tag, true).clear();
        } else {
            held.remove(tag);
        }
    }

    // ---- events --------------------------------------------------------------------------------

    private void handle(Event event) throws IOException {
        switch (event) {
            case Event.Delivered message -> delivered(message);
            case Event.Confirmed confirm -> confirmed(confirm);
            case Event.Returned back -> returned(back);
            case Event.ConsumerEnded ended -> {
                consumerEnded = true;
                if (ended.byBroker()) {
                    end(BulkEnd.SOURCE_GONE, GONE);
                }
            }
            case Event.Lost gone -> throw new IOException(gone.signal());
        }
    }

    private void delivered(Event.Delivered message) throws IOException {
        Held mine = new Held(message.body(), MessageCodec.earlierDeliveries(message.properties()));
        largest = Math.max(largest, message.body().length);
        held.put(message.tag(), mine);
        delivered = message.tag();
        checkTime();
        if (end != null) {
            return;
        }
        String user = message.properties().getUserId();
        if (user != null && !plan.impersonates() && !plan.account().equals(Optional.of(user))) {
            end(
                    BulkEnd.MESSAGE_REFUSED,
                    "The next message names another user as its sender (user-id), and RabbitMQ takes such a message only"
                            + " from that user or from an account with the impersonator tag.");
            return;
        }
        long size = size(message);
        if (size > bytesLeft) {
            end(BulkEnd.TARGET_REFUSED, NO_ROOM);
            return;
        }
        if (abandoned) {
            throw new IOException("The caller no longer waits.");
        }
        bytesLeft -= size;
        mine.state = State.SENT;
        outstanding++;
        channel().basicPublish("", plan.target().name(), true, properties(message.properties()), message.body());
    }

    /**
     * What the message takes from a limit in bytes, at the most. A classic queue counts the body; a quorum queue of a
     * later release also counts the properties, and guesses {@link #HEADER_GUESS} for each header when the broker changed them.
     */
    private long size(Event.Delivered message) throws IOException {
        if (plan.bytesRoom().isEmpty()) {
            return 0;
        }
        AMQP.BasicProperties properties = message.properties();
        int headers =
                properties.getHeaders() == null ? 0 : properties.getHeaders().size();
        long encoded = properties.toFrame(1, message.body().length).size();
        return message.body().length + Math.max(encoded, HEADER_GUESS * (headers + ADDED_HEADERS));
    }

    /** The message's properties as they are, without the headers that would act again in the target. */
    private AMQP.BasicProperties properties(AMQP.BasicProperties properties) {
        Map<String, Object> headers = properties.getHeaders();
        if (headers == null || headers.keySet().stream().noneMatch(this::removed)) {
            return properties;
        }
        Map<String, Object> kept = new HashMap<>(headers);
        kept.keySet().removeIf(this::removed);
        return properties.builder().headers(kept).build();
    }

    private boolean removed(String header) {
        return NEVER_COPIED.contains(header)
                || !plan.keepsDeathHistory()
                        && (header.equals(DEATH) || header.startsWith(FIRST_DEATH) || header.startsWith(LAST_DEATH));
    }

    private void confirmed(Event.Confirmed confirm) {
        Map<Long, Held> answered = confirm.multiple()
                ? held.headMap(confirm.number(), true)
                : held.subMap(confirm.number(), true, confirm.number(), true);
        for (Held message : answered.values()) {
            if (message.state == State.SENT) {
                message.state = confirm.taken() ? State.CONFIRMED : State.REFUSED;
                outstanding--;
            }
        }
        if (!confirm.taken()) {
            end(BulkEnd.TARGET_REFUSED, "The target refused a message: it is full, or it cannot take messages now.");
        }
    }

    /**
     * The target is gone. A return does not carry the message's number, and the broker confirms a returned message like
     * any other, so from the first message that equals it on, no confirm is believed.
     */
    private void returned(Event.Returned back) {
        returned++;
        if (firstReturned == Long.MAX_VALUE) {
            long first = Long.MAX_VALUE;
            for (Map.Entry<Long, Held> entry : held.entrySet()) {
                if (entry.getValue().state == State.SENT) {
                    first = Math.min(first, entry.getKey());
                    if (entry.getValue().is(back.body())) {
                        first = entry.getKey();
                        break;
                    }
                }
            }
            firstReturned = first;
        }
        if (end == null || end == BulkEnd.TARGET_REFUSED) {
            targetGone(
                    back.code() == NO_ROUTE
                            ? TARGET_GONE
                            : "RabbitMQ returned a message with code " + back.code() + ".");
        }
    }

    private void end(BulkEnd why, String text) {
        if (end == null) {
            end = why;
            reason = text;
        }
    }

    // ---- the end -------------------------------------------------------------------------------

    /**
     * Handles events until the consumer has ended and every publish is confirmed. With {@code patience}, gives up when
     * nothing arrives for that long.
     */
    private void awaitConfirms(@Nullable Duration patience) throws IOException, InterruptedException {
        long quietSince = System.nanoTime();
        while (!consumerEnded || outstanding > 0) {
            if (patience == null) {
                checkTime();
                if (end != null) {
                    return;
                }
            } else if (System.nanoTime() - quietSince > patience.toNanos()) {
                return;
            }
            Event event = next();
            if (event != null) {
                handle(event);
                quietSince = System.nanoTime();
            }
        }
    }

    /** Handles events until every publish so far is confirmed. */
    private void awaitPublished() throws IOException, InterruptedException {
        while (end == null && outstanding > 0) {
            Event event = next();
            if (event != null) {
                handle(event);
            }
            checkTime();
        }
    }

    /** The next event, or null when none comes for a moment. Ends the move when it finds that the target is gone. */
    private @Nullable Event next() throws InterruptedException {
        Event event = events.poll(IDLE.toMillis(), TimeUnit.MILLISECONDS);
        if (event != null) {
            heard = System.nanoTime();
        } else if (end == null && outstanding > 0 && System.nanoTime() - heard > SILENCE.toNanos()) {
            String gone = targetGone();
            silent = gone != null && events.isEmpty();
            heard = System.nanoTime();
            if (gone != null && silent) {
                targetGone(gone);
            }
        }
        return event;
    }

    /** Stopped before the end: waits for the confirms on the way, acknowledges what is moved and gives the rest back. */
    private BulkOutcome stop() throws IOException, InterruptedException {
        if (silent) {
            Count left =
                    Count.unavailable("What was in hand comes back to the source when the broker ends the channel.");
            return outcome(BulkEnd.TARGET_GONE, left, inHand(), true);
        }
        cancel();
        awaitConfirms(LAST_CONFIRMS);
        acknowledgeMoved();
        long unknown = unknown();
        if (end == BulkEnd.SOURCE_GONE) {
            return outcome(BulkEnd.SOURCE_GONE, SOURCE_GONE, unknown, true);
        }
        // For a classic queue the answer also says that the acknowledgements are done.
        OptionalLong there = there();
        if (!held.isEmpty() && plan.nackReturns()) {
            channel().basicNack(held.lastKey(), true, true);
        }
        if (end == BulkEnd.TARGET_REFUSED) {
            String gone = targetGone();
            if (gone != null) {
                targetGone(gone);
            }
        }
        // Nothing proves to a quorum queue's channel that an acknowledgement arrived, whenever it was sent.
        boolean known = acknowledged == 0 || !plan.quorum();
        Count left = there.isPresent() ? left(there.getAsLong() - unknown) : Count.unavailable(SILENT);
        return outcome(end == null ? BulkEnd.PARTIAL : end, left, unknown, unknown > 0 || !known);
    }

    /**
     * Acknowledges every message that is known to be in the target: up to the first that is not with one frame, and
     * those after it one by one.
     */
    private void acknowledgeMoved() throws IOException {
        long unbroken = 0;
        for (Map.Entry<Long, Held> entry : held.entrySet()) {
            if (!moved(entry)) {
                break;
            }
            unbroken = entry.getKey();
        }
        long moved = acknowledged;
        if (unbroken > 0) {
            moved += held.headMap(unbroken, true).size();
            acknowledge(unbroken, true);
            acknowledged = moved;
        }
        int row = 0;
        for (Map.Entry<Long, Held> entry : List.copyOf(held.entrySet())) {
            if (moved(entry)) {
                acknowledge(entry.getKey(), false);
                acknowledged = ++moved;
                if (++row % ACKS_IN_A_ROW == 0) {
                    saysReady();
                }
            }
        }
    }

    /**
     * Why the target cannot be reached, or null, after an internal error, which is how RabbitMQ 3.13 answers a publish that meets a
     * quorum queue while it is deleted. The error closes the connection, and the queue can still be there for a moment.
     */
    private @Nullable String targetGoes() {
        Deadline settled = Deadline.after(DELETED, clock);
        while (!settled.expired(clock) && !deadline.expired(clock)) {
            String gone = targetGone();
            if (gone != null) {
                return gone;
            }
            try {
                Thread.sleep(100);
            } catch (InterruptedException _) {
                Thread.currentThread().interrupt();
                return null;
            }
        }
        return null;
    }

    /**
     * Why the target cannot be reached, or null when it can, or when that cannot be asked. A quorum queue that is deleted
     * refuses what it had not stored yet, as a full one does. RabbitMQ answers 404 for a queue whose node is down and for
     * one that has stopped as well, and only the text tells them from a deleted one.
     */
    private @Nullable String targetGone() {
        try {
            new AmqpCalls(connections, clock)
                    .queueDeclarePassive(
                            plan.target().path().segments().getFirst(),
                            plan.target().name(),
                            deadline);
            return null;
        } catch (BrokerException e) {
            if (e.status() != Status.NOT_FOUND) {
                return null;
            }
            String text = e.getMessage();
            return text != null && text.contains("(NOT_FOUND - no queue ") ? TARGET_DELETED : TARGET_DOWN;
        }
    }

    private void targetGone(String text) {
        end = BulkEnd.TARGET_GONE;
        reason = text;
    }

    private boolean moved(Map.Entry<Long, Held> entry) {
        return entry.getValue().state == State.CONFIRMED && entry.getKey() < firstReturned;
    }

    /** Of the messages still in hand, how many may be in the target: published, and neither confirmed nor refused. */
    private long unknown() {
        long before = 0;
        long after = 0;
        for (Map.Entry<Long, Held> entry : held.entrySet()) {
            State state = entry.getValue().state;
            if (entry.getKey() >= firstReturned && (state == State.SENT || state == State.CONFIRMED)) {
                after++;
            } else if (state == State.SENT) {
                before++;
            }
        }
        // The broker returned some of those after the first return; when it is all of them, none is in doubt.
        return before + Math.max(0, after - returned);
    }

    /**
     * What is left of the messages asked for, when the source holds {@code there} that are certainly not in the target.
     * Not known when the source drops or dead-letters one that is given back.
     */
    private Count left(long there) {
        OptionalLong limit = plan.returnLimit();
        if (limit.isPresent() && held.values().stream().anyMatch(message -> message.earlier >= limit.getAsLong())) {
            return Count.unavailable(
                    "The source drops or dead-letters a message that was given back too often, and some"
                            + " in hand had reached its delivery limit.");
        }
        return Count.estimate(Math.clamp(there, 0, plan.maximum() - acknowledged - unknown()));
    }

    private BulkOutcome outcome(BulkEnd why, Count left, long unknown, boolean mayRepeat) {
        return new BulkOutcome(
                acknowledged, List.of(), reason, why, left, unknown, mayRepeat && acknowledged + unknown > 0);
    }

    /** Of the messages in hand, how many were published. Without the channel none of them can be acknowledged. */
    private long inHand() {
        return held.values().stream()
                .filter(message -> message.state == State.SENT || message.state == State.CONFIRMED)
                .count();
    }

    /** The channel is gone. The broker gives back what was not acknowledged, whether or not the target has it. */
    private BulkOutcome lost(Exception cause) {
        BrokerException because = LinkEnv.failure(cause, Optional.empty());
        failure = because;
        long unknown = inHand();
        boolean confirmed = held.values().stream().anyMatch(message -> message.state == State.CONFIRMED);
        if (because.status() == Status.PERMISSION_DENIED && acknowledged == 0 && !confirmed) {
            // The account may not read the source or publish to the target, so the broker took none of them.
            unknown = 0;
        }
        if (because.status() == Status.NOT_FOUND) {
            reason = GONE;
            return outcome(BulkEnd.SOURCE_GONE, SOURCE_GONE, unknown, true);
        }
        String text = because.getMessage() == null ? "The connection was lost." : because.getMessage();
        String gone =
                INTERNAL_ERROR.equals(because.info().metadata().get(RabbitMqErrors.REPLY_CODE)) ? targetGoes() : null;
        return new BulkOutcome(
                acknowledged,
                List.of(),
                gone != null ? gone : text,
                gone != null ? BulkEnd.TARGET_GONE : BulkEnd.LINK_LOST,
                Count.unavailable("The connection was lost before the source could be counted."),
                unknown,
                acknowledged + unknown > 0);
    }

    private void close() {
        Channel open = channel;
        try {
            if (open != null && open.isOpen()) {
                open.close();
            }
        } catch (IOException | TimeoutException | ShutdownSignalException _) {
            // The channel is gone either way.
        }
    }
}
