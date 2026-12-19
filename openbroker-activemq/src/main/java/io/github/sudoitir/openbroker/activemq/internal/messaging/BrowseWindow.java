package io.github.sudoitir.openbroker.activemq.internal.messaging;

import io.github.sudoitir.openbroker.activemq.ActiveMqRemedies;
import io.github.sudoitir.openbroker.activemq.internal.Refusals;
import io.github.sudoitir.openbroker.messaging.BrowseBound;
import io.github.sudoitir.openbroker.messaging.Count;
import io.github.sudoitir.openbroker.messaging.Cursor;
import io.github.sudoitir.openbroker.messaging.Denominator;
import io.github.sudoitir.openbroker.messaging.Total;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.function.LongSupplier;

/**
 * What a browse says about itself. An OpenWire browser reads a queue from its head and the broker ends it where its
 * own window ends ({@code maxBrowsePageSize}), so a browse reaches the whole queue only when the window does. This
 * class decides, from what the browse saw and what management says of the queue's size, the page's total, whether the
 * broker bounded it, and where the next page starts. It never guesses: a total is exact only when the window covered
 * the queue, and a bound is claimed only when the window is known to fall short, or said unchecked when management
 * cannot tell.
 */
final class BrowseWindow {

    /** The prefix of a browse cursor: how many matching messages the pages before it covered. */
    static final String CURSOR_PREFIX = "activemq.skip:";

    private BrowseWindow() {}

    /**
     * What the browse saw.
     *
     * @param queue the queue's name, for the remedy
     * @param filtered whether the browse had a selector
     * @param skipped the matching messages the cursor skipped
     * @param collected the matching messages on this page
     * @param beyond the matching messages the window holds after this page
     * @param exhausted whether the browser ran out of messages, rather than the scan stopping at its cap
     * @param size the queue's size from management, or empty when management could not say
     * @param sizeUnavailable why the size is not known, when it is not
     * @param browseWindow the broker's own browse page size for the queue, read from management, or empty when not read
     * @param unfilteredWindow how many messages an unfiltered browse reaches, inferred by browsing; asked only when a
     *     total needs it and {@code browseWindow} is not known
     */
    record Facts(
            String queue,
            boolean filtered,
            long skipped,
            long collected,
            long beyond,
            boolean exhausted,
            OptionalLong size,
            String sizeUnavailable,
            OptionalLong browseWindow,
            LongSupplier unfilteredWindow) {

        /** How many messages an unfiltered browse reaches: the broker's read window when known, else inferred. */
        long window() {
            return browseWindow.isPresent() ? browseWindow.getAsLong() : unfilteredWindow.getAsLong();
        }
    }

    /** What the page reports. */
    record Report(Total total, Optional<BrowseBound> bound, Optional<Cursor> next) {}

    static Report report(Facts f) {
        long matches = f.skipped() + f.collected() + f.beyond();
        boolean more = f.beyond() > 0;
        Optional<Cursor> next = more ? Optional.of(cursor(f.skipped() + f.collected())) : Optional.empty();
        boolean sizeKnown = f.size().isPresent();
        boolean covered;
        if (!sizeKnown) {
            covered = false;
        } else if (f.filtered()) {
            covered = f.exhausted() && f.window() >= f.size().getAsLong();
        } else {
            covered = f.exhausted() && matches >= f.size().getAsLong();
        }
        Total total;
        if (!f.filtered()) {
            total = new Total(
                    Denominator.ALL,
                    sizeKnown
                            ? Count.exact(f.size().getAsLong())
                            : Count.unavailable("The queue's size could not be read: " + f.sizeUnavailable()));
        } else if (covered) {
            total = new Total(Denominator.MATCHING, Count.exact(matches));
        } else {
            total = new Total(
                    Denominator.MATCHING,
                    Count.unavailable(
                            sizeKnown
                                    ? "The broker's browse window does not reach the whole queue, so the messages that match"
                                            + " cannot be counted exactly."
                                    : "The queue's size could not be read, so the browse window cannot be checked against it: "
                                            + f.sizeUnavailable()));
        }
        Optional<BrowseBound> bound = Optional.empty();
        if (!more && f.exhausted()) {
            if (!sizeKnown) {
                bound = Optional.of(new BrowseBound(
                        "The broker ended this browse, and the queue's size could not be read, so it cannot be told"
                                + " whether the browse window reached the whole queue: " + f.sizeUnavailable(),
                        Optional.empty()));
            } else if (!covered) {
                long reached = f.filtered() ? f.window() : matches;
                bound = Optional.of(new BrowseBound(
                        "The broker's browse window reached " + reached + " of the queue's "
                                + f.size().getAsLong()
                                + " messages, so the rest cannot be browsed (messages a consumer holds are not"
                                + " browsable either).",
                        Optional.of(ActiveMqRemedies.maxBrowsePageSize(
                                f.queue(), f.size().getAsLong()))));
            }
        }
        return new Report(total, bound, next);
    }

    static Cursor cursor(long skip) {
        return new Cursor(CURSOR_PREFIX + skip);
    }

    /** How many matching messages a cursor skips. */
    static long skip(Cursor cursor) {
        if (!cursor.token().startsWith(CURSOR_PREFIX)) {
            throw Refusals.invalid("Not an ActiveMQ Classic browse cursor.");
        }
        try {
            long skip = Long.parseLong(cursor.token().substring(CURSOR_PREFIX.length()));
            if (skip < 0) {
                throw Refusals.invalid("Not an ActiveMQ Classic browse cursor.");
            }
            return skip;
        } catch (NumberFormatException e) {
            throw Refusals.invalid("Not an ActiveMQ Classic browse cursor.");
        }
    }
}
