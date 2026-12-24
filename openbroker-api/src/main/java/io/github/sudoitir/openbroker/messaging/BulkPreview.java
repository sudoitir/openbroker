package io.github.sudoitir.openbroker.messaging;

import io.github.sudoitir.openbroker.Incubating;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * What a bulk action would do now, without doing it. The driver checks everything again when the action starts, so a
 * preview that refuses nothing is not a promise.
 *
 * @param messages how many messages it would handle
 * @param room how many more messages the target takes before its limit, or empty when it has none
 * @param guarantee what happens to a message when the action is interrupted
 * @param promise the same in one sentence, for a person
 * @param notices what to know before running it
 */
@Incubating
public record BulkPreview(
        Count messages, Optional<Count> room, Guarantee guarantee, String promise, List<BulkNotice> notices) {

    public BulkPreview {
        Objects.requireNonNull(messages, "messages");
        Objects.requireNonNull(room, "room");
        Objects.requireNonNull(guarantee, "guarantee");
        Objects.requireNonNull(promise, "promise");
        notices = List.copyOf(notices);
    }

    /** Whether the driver would refuse the action. */
    public boolean refused() {
        return notices.stream().anyMatch(BulkNotice::refuses);
    }
}
