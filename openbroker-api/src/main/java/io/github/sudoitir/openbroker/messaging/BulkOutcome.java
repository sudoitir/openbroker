package io.github.sudoitir.openbroker.messaging;

import io.github.sudoitir.openbroker.Incubating;
import java.util.List;
import java.util.Objects;

/**
 * What a bulk action did: how many it handled, and which selected messages it did not, and why.
 *
 * @param done how many messages it handled. For a move: confirmed by the target, then taken off the source
 * @param notDone the selected messages it did not handle, where the system can name them
 * @param notDoneReason why it ended before it handled everything, or empty text
 * @param end why it ended
 * @param left how many of the messages asked for are still in the source, ready to be taken
 * @param unknown how many it had in hand and cannot place: each is in the source, in the target or in both
 * @param mayRepeat whether a message may be in the source and in the target. It is false only when the driver knows
 *     that everything counted in {@code done} has left the source and that nothing else reached the target. After a copy
 *     it is true, because a copy leaves the message where it is
 */
public record BulkOutcome(
        long done,
        List<MessageRef> notDone,
        String notDoneReason,
        @Incubating BulkEnd end,
        @Incubating Count left,
        @Incubating long unknown,
        @Incubating boolean mayRepeat) {

    public BulkOutcome {
        notDone = List.copyOf(notDone);
        Objects.requireNonNull(notDoneReason, "notDoneReason");
        Objects.requireNonNull(end, "end");
        Objects.requireNonNull(left, "left");
    }

    /**
     * The outcome of an action whose every message is accounted for, from a driver that does not say whether one may be
     * in both places: {@code mayRepeat} is true, for "not known to be safe".
     *
     * @deprecated decide it, with {@link #accounted}
     */
    @Deprecated
    public BulkOutcome(long done, List<MessageRef> notDone, String notDoneReason) {
        this(
                done,
                notDone,
                notDoneReason,
                notDone.isEmpty() ? BulkEnd.COMPLETE : BulkEnd.PARTIAL,
                Count.exact(notDone.size()),
                0,
                true);
    }

    /**
     * The outcome of an action whose every message is accounted for: done, or named in {@code notDone}.
     *
     * @param mayRepeat what the driver knows about it, as in {@link BulkOutcome}
     */
    @Incubating
    public static BulkOutcome accounted(long done, List<MessageRef> notDone, String notDoneReason, boolean mayRepeat) {
        return new BulkOutcome(
                done,
                notDone,
                notDoneReason,
                notDone.isEmpty() ? BulkEnd.COMPLETE : BulkEnd.PARTIAL,
                Count.exact(notDone.size()),
                0,
                mayRepeat);
    }

    /**
     * The outcome of an action that handled every message. As with the constructor, {@code mayRepeat} is true.
     *
     * @deprecated decide it, with {@link #accounted}
     */
    @Deprecated
    public static BulkOutcome of(long done) {
        return new BulkOutcome(done, List.of(), "");
    }
}
