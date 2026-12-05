package io.github.sudoitir.openbroker.kafka.admin;

import io.github.sudoitir.openbroker.BrokerException;
import io.github.sudoitir.openbroker.Deadline;
import io.github.sudoitir.openbroker.Dispatch;
import io.github.sudoitir.openbroker.ErrorReasons;
import io.github.sudoitir.openbroker.Status;
import io.github.sudoitir.openbroker.messaging.BrowsePage;
import io.github.sudoitir.openbroker.messaging.BrowseRequest;
import io.github.sudoitir.openbroker.messaging.Message;
import io.github.sudoitir.openbroker.messaging.MessageRef;
import io.github.sudoitir.openbroker.messaging.Position;
import io.github.sudoitir.openbroker.messaging.Selection;
import io.github.sudoitir.openbroker.model.PartitionId;
import io.github.sudoitir.openbroker.model.ResourceId;
import io.github.sudoitir.openbroker.model.Scope;
import io.github.sudoitir.openbroker.model.Shard;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.function.Consumer;
import org.apache.kafka.common.TopicPartition;

/**
 * Finds the records a copy names, by partition and offset, and hands each to a sender. A log copy
 * names its records: it reads each from where it is kept, never by a filter, because a filter would
 * need every record read.
 */
final class RecordCopier {

    /** The most references one copy accepts. */
    static final int MAX_REFS = 1000;

    private static final int PAGE = 500;

    private RecordCopier() {}

    /** The references a copy names. A selection by filter or of everything is refused. */
    static Selection.ById byId(Selection selection) {
        if (!(selection instanceof Selection.ById byId)) {
            throw KafkaErrors.refused(
                    Status.UNIMPLEMENTED,
                    ErrorReasons.NOT_SUPPORTED,
                    "A log copy names its records by partition and offset; Kafka cannot select by a filter or"
                            + " select every record without reading them all.");
        }
        if (byId.refs().size() > MAX_REFS) {
            throw Attrs.invalid("A copy accepts at most " + MAX_REFS + " references; "
                    + byId.refs().size() + " were given.");
        }
        return byId;
    }

    /**
     * The wanted offsets of each partition, in order. Every reference names the source; when the source is a
     * partition (`pinned`), a reference may also name its topic, with that partition.
     */
    static Map<Integer, TreeSet<Long>> group(
            Set<MessageRef> refs, ResourceId source, String topic, Optional<Integer> pinned) {
        ResourceId parent = ResourceId.of("kafka.topic", topic);
        Map<Integer, TreeSet<Long>> out = new TreeMap<>();
        for (MessageRef ref : refs) {
            if (!ref.source().equals(source)
                    && !(pinned.isPresent() && ref.source().equals(parent))) {
                throw Attrs.invalid("A reference names " + ref.source() + ", and the source is " + source + ".");
            }
            if (!(ref.shard() instanceof Shard.Partition shard)) {
                throw Attrs.invalid("A Kafka record is named by partition and offset, not by " + ref.shard() + ".");
            }
            int partition = Seeks.number(shard);
            long offset;
            try {
                offset = Long.parseLong(ref.position());
            } catch (NumberFormatException e) {
                throw Attrs.invalid("A Kafka offset is a number: " + ref.position());
            }
            if (pinned.isPresent() && pinned.get() != partition) {
                throw Attrs.invalid("The source is partition " + pinned.get() + ", and a reference names partition "
                        + partition + ".");
            }
            out.computeIfAbsent(partition, p -> new TreeSet<>()).add(offset);
        }
        return out;
    }

    /** The target partition, when one is named, must exist in the target topic's partitions. */
    static void requirePartition(String topic, Optional<Integer> partition, List<TopicPartition> partitions) {
        if (partition.isPresent() && partitions.stream().noneMatch(tp -> tp.partition() == partition.get())) {
            throw Attrs.invalid("The target topic " + topic + " has " + partitions.size()
                    + " partitions, and partition " + partition.get() + " is not one of them.");
        }
    }

    /** A written record's reference and the wait for the broker's acknowledgement, which throws when it fails. */
    record Pending(MessageRef ref, Runnable acknowledgement) {}

    /** How the writes ended: what the broker acknowledged, what it did not, and whether any may still be written. */
    record Settled(List<MessageRef> acknowledged, List<MessageRef> notDone, String failure, boolean inDoubt) {}

    /**
     * Waits for each write in turn. A wait that is cancelled stops the waiting: that write and every one
     * after it count as in doubt, never as refused, because the broker may have written them.
     */
    static Settled settle(List<Pending> pending) {
        List<MessageRef> acknowledged = new ArrayList<>();
        List<MessageRef> notDone = new ArrayList<>();
        String failure = "";
        boolean inDoubt = false;
        for (int i = 0; i < pending.size(); i++) {
            Pending one = pending.get(i);
            try {
                one.acknowledgement().run();
                acknowledged.add(one.ref());
            } catch (BrokerException e) {
                notDone.add(one.ref());
                if (e.status() == Status.CANCELLED) {
                    pending.subList(i + 1, pending.size()).forEach(rest -> notDone.add(rest.ref()));
                    return new Settled(acknowledged, notDone, failure, true);
                }
                if (e.dispatch() == Dispatch.IN_DOUBT) {
                    inDoubt = true;
                } else {
                    failure = e.getMessage();
                }
            }
        }
        return new Settled(acknowledged, notDone, failure, inDoubt);
    }

    /** The requested references that no acknowledged record accounts for, by partition and offset. */
    static List<MessageRef> notAcknowledged(Set<MessageRef> requested, Collection<MessageRef> acknowledged) {
        Set<List<Object>> done = new HashSet<>();
        for (MessageRef ref : acknowledged) {
            done.add(List.of(ref.shard(), ref.position()));
        }
        return requested.stream()
                .filter(ref -> !done.contains(List.of(ref.shard(), ref.position())))
                .toList();
    }

    /**
     * Reads the wanted records and passes each to {@code send}; returns the references whose offset
     * holds no record (before the log's start, past its end, or removed by compaction or a
     * transaction marker).
     */
    static List<MessageRef> copy(
            Context context,
            ResourceId source,
            String topic,
            Map<Integer, TreeSet<Long>> wanted,
            Deadline deadline,
            Consumer<Message> send) {
        List<MessageRef> gone = new ArrayList<>();
        List<TopicPartition> all = Offsets.partitions(context, topic);
        for (Map.Entry<Integer, TreeSet<Long>> entry : wanted.entrySet()) {
            int number = entry.getKey();
            TreeSet<Long> offsets = new TreeSet<>(entry.getValue());
            TopicPartition tp = all.stream()
                    .filter(candidate -> candidate.partition() == number)
                    .findFirst()
                    .orElse(null);
            if (tp != null) {
                Map<TopicPartition, Long> first = Offsets.earliest(context, List.of(tp));
                Map<TopicPartition, Long> end = Offsets.latest(context, List.of(tp));
                TreeSet<Long> outside = new TreeSet<>(offsets.headSet(first.get(tp), false));
                outside.addAll(offsets.tailSet(end.get(tp), true));
                offsets.removeAll(outside);
                gone.addAll(refs(source, number, outside));
                read(context, source, topic, number, offsets, deadline, send, gone);
            }
            gone.addAll(refs(source, number, offsets));
        }
        return gone;
    }

    /** Reads forward through one partition, jumping over offsets nobody asked for; an offset left in {@code offsets} was not found. */
    private static void read(
            Context context,
            ResourceId source,
            String topic,
            int number,
            TreeSet<Long> offsets,
            Deadline deadline,
            Consumer<Message> send,
            List<MessageRef> gone) {
        Shard shard = Shard.partition(PartitionId.of(String.valueOf(number)));
        Scope scope = Scope.shards(Set.of(shard));
        while (!offsets.isEmpty()) {
            BrowseRequest request = new BrowseRequest(
                    new Position.AtOffsets(Map.of(shard, offsets.first())), PAGE, Optional.empty(), Long.MAX_VALUE);
            BrowsePage page = Browsing.browse(context, source, topic, scope, request, deadline);
            if (page.messages().isEmpty()) {
                return;
            }
            long last = -1;
            for (Message message : page.messages()) {
                last = Long.parseLong(message.ref().position());
                if (offsets.remove(last)) {
                    send.accept(message);
                }
            }
            // An offset read past without a record (compacted away, a marker) is gone.
            Set<Long> passed = offsets.headSet(last, true);
            gone.addAll(refs(source, number, passed));
            passed.clear();
        }
    }

    private static List<MessageRef> refs(ResourceId source, int partition, Set<Long> offsets) {
        Shard shard = Shard.partition(PartitionId.of(String.valueOf(partition)));
        return offsets.stream()
                .map(offset -> new MessageRef(source, shard, String.valueOf(offset)))
                .toList();
    }
}
