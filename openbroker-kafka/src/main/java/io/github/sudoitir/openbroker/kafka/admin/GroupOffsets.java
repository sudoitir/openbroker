package io.github.sudoitir.openbroker.kafka.admin;

import io.github.sudoitir.openbroker.BrokerException;
import io.github.sudoitir.openbroker.Status;
import io.github.sudoitir.openbroker.support.Deadlines;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.function.Function;
import org.apache.kafka.clients.admin.GroupListing;
import org.apache.kafka.clients.admin.ListConsumerGroupOffsetsOptions;
import org.apache.kafka.clients.admin.ListConsumerGroupOffsetsResult;
import org.apache.kafka.clients.admin.ListConsumerGroupOffsetsSpec;
import org.apache.kafka.clients.admin.ListShareGroupOffsetsOptions;
import org.apache.kafka.clients.admin.ListShareGroupOffsetsResult;
import org.apache.kafka.clients.admin.ListShareGroupOffsetsSpec;
import org.apache.kafka.clients.admin.ListStreamsGroupOffsetsOptions;
import org.apache.kafka.clients.admin.ListStreamsGroupOffsetsResult;
import org.apache.kafka.clients.admin.ListStreamsGroupOffsetsSpec;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.TimeoutException;

/**
 * Where groups stand, read so that many groups cost no more than they must.
 *
 * <p>Before Kafka 3.0 a broker answers for one group in a request. Asked for many groups in one call, the Admin client
 * then sends them to a coordinator one after another, and waits its retry backoff between two: a hundred groups take
 * half a minute. A call for each group has no such wait, so on those clusters the groups are asked one by one, a
 * window at a time.
 */
final class GroupOffsets {

    /** How many groups are asked at once where a request holds one group. */
    static final int WINDOW = 200;

    /** What a preview keeps of its deadline for the reads that follow the groups. */
    private static final Duration RESERVE = Duration.ofSeconds(2);

    private GroupOffsets() {}

    /**
     * The groups that stand somewhere on the partitions asked for, and how many groups were not read, because the time
     * ran out or their type is one this driver does not know.
     */
    record Standings(Map<String, Map<TopicPartition, Long>> offsets, int unread) {

        /** What a preview says about the groups it could not read, or an empty string when it read them all. */
        String note(String consequence) {
            return unread == 0
                    ? ""
                    : unread + (unread == 1 ? " group" : " groups")
                            + " could not be read, so more groups than those named may "
                            + consequence + ".";
        }
    }

    /**
     * Where the consumer groups stand on what each spec asks for. A group that cannot be read fails the call, and the
     * offset of a partition without a commit is null.
     */
    static Map<String, Map<TopicPartition, Long>> consumers(
            Context context, Map<String, ListConsumerGroupOffsetsSpec> specs) {
        Collector found = new Collector(context.await(), true);
        consumers(context, specs, found);
        return found.offsets;
    }

    /**
     * Where every group of {@code groups} stands on {@code partitions}, within the call's deadline less what the caller
     * still needs of it. A group whose offsets do not arrive in time is counted, never left out in silence; any other
     * failure fails the call.
     */
    static Standings on(Context context, Collection<GroupListing> groups, Collection<TopicPartition> partitions) {
        Map<String, ListConsumerGroupOffsetsSpec> consumers = new LinkedHashMap<>();
        Map<String, ListShareGroupOffsetsSpec> shares = new LinkedHashMap<>();
        Map<String, ListStreamsGroupOffsetsSpec> streams = new LinkedHashMap<>();
        int unknown = 0;
        for (GroupListing group : groups) {
            String id = group.groupId();
            switch (GroupInfo.typeOf(group)) {
                case CONSUMER, CLASSIC ->
                    consumers.put(id, new ListConsumerGroupOffsetsSpec().topicPartitions(partitions));
                case SHARE -> shares.put(id, new ListShareGroupOffsetsSpec().topicPartitions(partitions));
                case STREAMS -> streams.put(id, new ListStreamsGroupOffsetsSpec().topicPartitions(partitions));
                case UNKNOWN -> unknown++;
            }
        }
        Context bounded = context.with(context.await().reserving(RESERVE));
        int timeout = bounded.await().timeoutMs();
        Collector found = new Collector(bounded.await(), false);
        consumers(bounded, consumers, found);
        if (!streams.isEmpty()) {
            ListStreamsGroupOffsetsResult result = context.admin()
                    .listStreamsGroupOffsets(streams, new ListStreamsGroupOffsetsOptions().timeoutMs(timeout));
            found.take(futures(streams.keySet(), result::partitionsToOffsetAndMetadata), at -> at.offset());
        }
        if (!shares.isEmpty()) {
            ListShareGroupOffsetsResult result = context.admin()
                    .listShareGroupOffsets(shares, new ListShareGroupOffsetsOptions().timeoutMs(timeout));
            found.take(futures(shares.keySet(), result::partitionsToOffsetInfo), at -> at.startOffset());
        }
        Map<String, Map<TopicPartition, Long>> standing = new TreeMap<>();
        found.offsets.forEach((group, offsets) -> {
            Map<TopicPartition, Long> at = new HashMap<>(offsets);
            at.values().removeIf(offset -> offset == null);
            if (!at.isEmpty()) {
                standing.put(group, at);
            }
        });
        return new Standings(standing, found.unread + unknown);
    }

    private static void consumers(Context context, Map<String, ListConsumerGroupOffsetsSpec> specs, Collector found) {
        if (specs.isEmpty()) {
            return;
        }
        if (specs.size() == 1 || batched(context)) {
            found.take(futures(specs.keySet(), ask(context, specs)::partitionsToOffsetAndMetadata), at -> at.offset());
            return;
        }
        List<String> ids = new ArrayList<>(specs.keySet());
        for (int from = 0; from < ids.size(); from += WINDOW) {
            List<String> window = ids.subList(from, Math.min(from + WINDOW, ids.size()));
            if (context.await().expired()) {
                found.skip(window.size());
                continue;
            }
            found.take(
                    futures(
                            window,
                            id -> ask(context, Map.of(id, specs.get(id))).partitionsToOffsetAndMetadata(id)),
                    at -> at.offset());
        }
    }

    private static ListConsumerGroupOffsetsResult ask(
            Context context, Map<String, ListConsumerGroupOffsetsSpec> specs) {
        return context.admin()
                .listConsumerGroupOffsets(
                        specs,
                        new ListConsumerGroupOffsetsOptions()
                                .timeoutMs(context.await().timeoutMs()));
    }

    /** Whether every broker takes many groups in one request. A table no broker answered says no, which always works. */
    private static boolean batched(Context context) {
        ApiVersions.Keys keys = context.cluster()
                .apis(
                        context.admin(),
                        context.await(),
                        Deadlines.current(context.cluster().options()))
                .keys();
        return keys.serves(ApiRequirements.OFFSET_FETCH, ApiRequirements.OFFSET_FETCH_BATCHED)
                && keys.serves(ApiRequirements.FIND_COORDINATOR, ApiRequirements.FIND_COORDINATOR_BATCHED);
    }

    private static <T> Map<String, KafkaFuture<T>> futures(
            Collection<String> groups, Function<String, KafkaFuture<T>> future) {
        Map<String, KafkaFuture<T>> out = new LinkedHashMap<>();
        groups.forEach(group -> out.put(group, future.apply(group)));
        return out;
    }

    /** What the groups answered so far. */
    private static final class Collector {

        private final Await await;
        private final boolean strict;
        private final Map<String, Map<TopicPartition, Long>> offsets = new HashMap<>();
        private int unread;

        /** With {@code strict} a group that does not answer in time fails the call; without, it is counted. */
        Collector(Await await, boolean strict) {
            this.await = await;
            this.strict = strict;
        }

        void skip(int groups) {
            if (strict) {
                throw await.exceeded();
            }
            unread += groups;
        }

        <T> void take(Map<String, KafkaFuture<Map<TopicPartition, T>>> asked, Function<T, Long> offset) {
            asked.forEach((group, future) -> {
                if (await.expired() && !future.isDone()) {
                    skip(1);
                    return;
                }
                try {
                    Map<TopicPartition, Long> at = new HashMap<>();
                    // A group that is gone by now stands nowhere.
                    await.found(future)
                            .orElse(Map.of())
                            .forEach((tp, value) -> at.put(tp, value == null ? null : offset.apply(value)));
                    offsets.put(group, at);
                } catch (BrokerException e) {
                    if (strict || !late(e)) {
                        throw e;
                    }
                    unread++;
                }
            });
        }

        private static boolean late(BrokerException e) {
            return e.status() == Status.DEADLINE_EXCEEDED || e.getCause() instanceof TimeoutException;
        }
    }
}
