package io.github.sudoitir.openbroker.kafka.admin;

import io.github.sudoitir.openbroker.BrokerException;
import io.github.sudoitir.openbroker.Status;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import org.apache.kafka.clients.admin.DescribeTopicsOptions;
import org.apache.kafka.clients.admin.ListOffsetsOptions;
import org.apache.kafka.clients.admin.ListOffsetsResult;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.common.IsolationLevel;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.TopicCollection;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.TopicPartitionInfo;

/** Log offsets of partitions: where they start, where they end, and where a time falls. */
final class Offsets {

    /** The end of a partition that could not be asked. */
    static final long UNANSWERED = -1;

    private Offsets() {}

    /** The partitions of each topic in one round; a topic that does not exist has none. */
    static Map<String, List<TopicPartition>> partitions(Context context, Collection<String> topics) {
        Reads reads = context.reads();
        return reads != null ? reads.partitions(context, topics) : ask(context, topics);
    }

    /** Asks the cluster for the partitions of the topics, all in one request. */
    static Map<String, List<TopicPartition>> ask(Context context, Collection<String> topics) {
        if (topics.isEmpty()) {
            return Map.of();
        }
        Map<String, KafkaFuture<TopicDescription>> pending = context.admin()
                .describeTopics(
                        TopicCollection.ofTopicNames(topics),
                        new DescribeTopicsOptions().timeoutMs(context.await().timeoutMs()))
                .topicNameValues();
        Map<String, List<TopicPartition>> out = new HashMap<>();
        for (String topic : topics) {
            try {
                out.put(
                        topic,
                        context.await().get(pending.get(topic)).partitions().stream()
                                .map(p -> new TopicPartition(topic, p.partition()))
                                .toList());
            } catch (BrokerException e) {
                if (e.status() != Status.NOT_FOUND) {
                    throw e;
                }
                out.put(topic, List.of());
            }
        }
        return out;
    }

    /** The partitions of a topic. */
    static List<TopicPartition> partitions(Context context, String topic) {
        TopicDescription description = context.await()
                .get(context.admin()
                        .describeTopics(
                                TopicCollection.ofTopicNames(List.of(topic)),
                                new DescribeTopicsOptions()
                                        .timeoutMs(context.await().timeoutMs()))
                        .topicNameValues()
                        .get(topic));
        return description.partitions().stream()
                .map(p -> new TopicPartition(topic, p.partition()))
                .toList();
    }

    static Map<TopicPartition, Long> earliest(Context context, Collection<TopicPartition> partitions) {
        Reads reads = context.reads();
        return reads != null ? reads.earliest(context, partitions) : askEarliest(context, partitions);
    }

    static Map<TopicPartition, Long> latest(Context context, Collection<TopicPartition> partitions) {
        Reads reads = context.reads();
        return reads != null ? reads.latest(context, partitions) : askLatest(context, partitions);
    }

    static Map<TopicPartition, Long> askEarliest(Context context, Collection<TopicPartition> partitions) {
        return list(context, partitions, OffsetSpec.earliest());
    }

    static Map<TopicPartition, Long> askLatest(Context context, Collection<TopicPartition> partitions) {
        return list(context, partitions, OffsetSpec.latest());
    }

    /**
     * Where each partition of the topics ends, by topic and partition number, records of open transactions included. One
     * that cannot say it is {@link #UNANSWERED}, and holds up none of the others: it has no leader, does not answer, or
     * misses a replica. With fewer replicas in sync than the topic asks for, a leader takes records without moving the end
     * it gives.
     */
    static Map<String, List<Long>> ends(Context context, Collection<TopicDescription> topics) {
        Map<TopicPartition, OffsetSpec> asked = new HashMap<>();
        for (TopicDescription topic : topics) {
            for (TopicPartitionInfo partition : topic.partitions()) {
                // The client asks for a missing leader again and again until the deadline.
                boolean led = partition.leader() != null && !partition.leader().isEmpty();
                if (led && partition.isr().size() >= partition.replicas().size()) {
                    asked.put(new TopicPartition(topic.name(), partition.partition()), OffsetSpec.latest());
                }
            }
        }
        ListOffsetsResult found = asked.isEmpty()
                ? null
                : context.admin()
                        .listOffsets(
                                asked,
                                new ListOffsetsOptions(IsolationLevel.READ_UNCOMMITTED)
                                        .timeoutMs(context.await().timeoutMs()));
        Map<String, List<Long>> ends = new HashMap<>();
        for (TopicDescription topic : topics) {
            List<Long> of = new ArrayList<>();
            for (TopicPartitionInfo partition : topic.partitions()) {
                TopicPartition tp = new TopicPartition(topic.name(), partition.partition());
                of.add(asked.containsKey(tp) ? endOf(context, found, tp) : UNANSWERED);
            }
            ends.put(topic.name(), List.copyOf(of));
        }
        return ends;
    }

    private static long endOf(Context context, ListOffsetsResult found, TopicPartition partition) {
        try {
            return context.await().get(found.partitionResult(partition)).offset();
        } catch (BrokerException e) {
            if (e.status() == Status.CANCELLED) {
                throw e;
            }
            return UNANSWERED;
        }
    }

    /** Offsets for an arbitrary spec, such as the local log start or the tiered offset. */
    static Map<TopicPartition, Long> spec(
            Context context, Collection<TopicPartition> partitions, OffsetSpec offsetSpec) {
        return list(context, partitions, offsetSpec);
    }

    /** The first offset at or after {@code epochMillis} on each partition, or the end where none is. */
    static Map<TopicPartition, Long> atTime(Context context, Collection<TopicPartition> partitions, long epochMillis) {
        Map<TopicPartition, Long> found = list(context, partitions, OffsetSpec.forTimestamp(epochMillis));
        List<TopicPartition> none = found.entrySet().stream()
                .filter(e -> e.getValue() < 0)
                .map(Map.Entry::getKey)
                .toList();
        if (!none.isEmpty()) {
            found.putAll(latest(context, none));
        }
        return found;
    }

    /**
     * The offset of each partition. A listing leaves out one whose topic is gone by now; any other call was made for these
     * partitions, and fails.
     */
    private static Map<TopicPartition, Long> list(
            Context context, Collection<TopicPartition> partitions, OffsetSpec spec) {
        if (partitions.isEmpty()) {
            return Map.of();
        }
        // Committed records only: what a read-committed group can still reach, so a transaction that is open or aborted
        // is not counted as waiting.
        if (context.reads() != null) {
            return listed(context, partitions, spec, IsolationLevel.READ_COMMITTED);
        }
        ListOffsetsResult found = ask(context, partitions, spec, IsolationLevel.READ_COMMITTED);
        Map<TopicPartition, Long> out = byPartition();
        for (TopicPartition p : Set.copyOf(partitions)) {
            out.put(p, context.await().get(found.partitionResult(p)).offset());
        }
        return out;
    }

    /** The offset of each partition, without those whose topic is gone by now. */
    static Map<TopicPartition, Long> listed(
            Context context, Collection<TopicPartition> partitions, OffsetSpec spec, IsolationLevel isolation) {
        Map<TopicPartition, Long> out = byPartition();
        context.await().askAgain(Set.copyOf(partitions), missing -> {
            ListOffsetsResult found = ask(context, missing, spec, isolation);
            Set<TopicPartition> still = new HashSet<>();
            for (TopicPartition p : missing) {
                context.await()
                        .found(found.partitionResult(p))
                        .ifPresentOrElse(info -> out.put(p, info.offset()), () -> still.add(p));
            }
            return still;
        });
        return out;
    }

    private static ListOffsetsResult ask(
            Context context, Collection<TopicPartition> partitions, OffsetSpec spec, IsolationLevel isolation) {
        Map<TopicPartition, OffsetSpec> request = new HashMap<>();
        partitions.forEach(p -> request.put(p, spec));
        return context.admin()
                .listOffsets(
                        request,
                        new ListOffsetsOptions(isolation)
                                .timeoutMs(context.await().timeoutMs()));
    }

    private static Map<TopicPartition, Long> byPartition() {
        return new TreeMap<>(Comparator.comparing(TopicPartition::topic).thenComparingInt(TopicPartition::partition));
    }
}
