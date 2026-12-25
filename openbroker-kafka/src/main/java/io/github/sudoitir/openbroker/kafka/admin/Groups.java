package io.github.sudoitir.openbroker.kafka.admin;

import io.github.sudoitir.openbroker.BrokerException;
import io.github.sudoitir.openbroker.ErrorReasons;
import io.github.sudoitir.openbroker.Status;
import io.github.sudoitir.openbroker.messaging.Count;
import io.github.sudoitir.openbroker.model.Attributes;
import io.github.sudoitir.openbroker.model.Kind;
import io.github.sudoitir.openbroker.model.MetricKeys;
import io.github.sudoitir.openbroker.model.MetricValue;
import io.github.sudoitir.openbroker.model.Placement;
import io.github.sudoitir.openbroker.model.Resource;
import io.github.sudoitir.openbroker.model.ResourceId;
import io.github.sudoitir.openbroker.model.ResourceQuery;
import io.github.sudoitir.openbroker.model.Scope;
import io.github.sudoitir.openbroker.model.StandardAttributes;
import io.github.sudoitir.openbroker.operation.Estimate;
import io.github.sudoitir.openbroker.operation.EtagBasis;
import io.github.sudoitir.openbroker.operation.Operation;
import io.github.sudoitir.openbroker.operation.OperationResult;
import io.github.sudoitir.openbroker.operation.PreconditionEnforcement;
import io.github.sudoitir.openbroker.operation.Preview;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;
import org.apache.kafka.clients.admin.DeleteConsumerGroupsOptions;
import org.apache.kafka.clients.admin.DeleteShareGroupsOptions;
import org.apache.kafka.clients.admin.GroupListing;
import org.apache.kafka.clients.admin.RemoveMembersFromConsumerGroupOptions;
import org.apache.kafka.common.GroupState;
import org.apache.kafka.common.GroupType;

/** Groups of every type: consumer, classic, share and streams. */
final class Groups implements Handler {

    private final Kind kind;

    Groups(Kind kind) {
        this.kind = kind;
    }

    @Override
    public Kind kind() {
        return kind;
    }

    @Override
    public Set<String> selectors() {
        return Set.of("type", "state");
    }

    static String typeName(GroupType type) {
        return type.toString().toLowerCase(Locale.ROOT);
    }

    @Override
    public List<Candidate> candidates(Context context, Listing listing) {
        var match = listing.names();
        Optional<String> type = listing.field("type");
        Optional<String> state = listing.field("state");
        List<Candidate> out = new ArrayList<>();
        for (GroupListing group : GroupInfo.list(context)) {
            String groupType = typeName(group.type().orElse(GroupType.UNKNOWN));
            String groupState = group.groupState()
                    .map(s -> s.toString().toLowerCase(Locale.ROOT))
                    .orElse("unknown");
            if (match.test(group.groupId())
                    && type.map(groupType::equalsIgnoreCase).orElse(true)
                    && state.map(groupState::equalsIgnoreCase).orElse(true)) {
                out.add(new Candidate(
                        GroupInfo.resourceId(group.groupId()),
                        List.of(Placement.instance(KafkaCluster.CLUSTER, Attributes.empty())),
                        Attributes.builder()
                                .putRaw(KafkaKinds.GROUP_TYPE, groupType)
                                .putRaw(KafkaKinds.GROUP_STATE, groupState)
                                .build()));
            }
        }
        out.sort(Comparator.comparing(c -> c.id().name()));
        return out;
    }

    @Override
    public List<Resource> resources(Context context, List<Candidate> page, Listing listing) {
        if (page.isEmpty()) {
            return List.of();
        }
        Set<String> names = new HashSet<>();
        page.forEach(c -> names.add(c.id().name()));
        List<GroupListing> listings = GroupInfo.list(context).stream()
                .filter(g -> names.contains(g.groupId()))
                .toList();
        Map<String, GroupInfo> described = GroupInfo.describe(context, listings);
        Set<String> undescribed = listings.stream()
                .filter(g -> !GroupInfo.describable(g))
                .map(GroupListing::groupId)
                .collect(Collectors.toSet());
        // One read of the configurations of the page's share groups, never one per group.
        Map<String, String> deadLetters = DeadLetters.of(
                context,
                listings.stream()
                        .filter(g -> GroupInfo.typeOf(g) == GroupType.SHARE)
                        .map(GroupListing::groupId)
                        .toList());
        List<Resource> out = new ArrayList<>();
        for (Candidate candidate : page) {
            Attributes.Builder attributes = Attributes.builder().putAll(candidate.attributes());
            GroupInfo info = described.get(candidate.id().name());
            if (info == null && !undescribed.contains(candidate.id().name())) {
                // Deleted since it was listed.
                continue;
            }
            if (info != null) {
                if (info.foreign()) {
                    attributes.putRaw(KafkaKinds.PROTOCOL_TYPE, info.protocol());
                } else {
                    attributes.putRaw(KafkaKinds.MEMBERS, (long) info.members().size());
                    attributes.put(
                            MetricKeys.CONSUMER_COUNT,
                            MetricValue.exact(info.members().size()));
                }
                info.epoch().ifPresent(e -> attributes.putRaw(KafkaKinds.GROUP_EPOCH, (long) e));
                info.coordinator().ifPresent(c -> attributes.putRaw(KafkaKinds.COORDINATOR, (long) c));
                if (!info.assignor().isEmpty()) {
                    attributes.putRaw(KafkaKinds.ASSIGNOR, info.assignor());
                }
                if (!info.topics().isEmpty()) {
                    attributes.putRaw(
                            KafkaKinds.GROUP_TOPICS,
                            info.topics().stream().sorted().toList());
                }
                if (!info.manageable()) {
                    attributes.putRaw(KafkaKinds.READ_ONLY_REASON, info.readOnlyReason());
                }
            }
            String deadLetter = deadLetters.get(candidate.id().name());
            if (deadLetter != null) {
                attributes.put(
                        StandardAttributes.DEAD_LETTER, Topics.id(deadLetter).format());
            }
            out.add(new Resource(
                    candidate.id(),
                    Attrs.project(attributes.build(), listing.query().projection()),
                    List.of(),
                    candidate.placements(),
                    context.now()));
        }
        return out;
    }

    @Override
    public Optional<Resource> find(Context context, ResourceId id) {
        Listing exact = new Listing(ResourceQuery.of(KafkaKinds.GROUP));
        List<Candidate> found = candidates(context, exact).stream()
                .filter(c -> c.id().equals(id))
                .toList();
        return resources(context, found, exact).stream().findFirst();
    }

    /** The description of a group; its listing is needed to know how to ask. */
    static GroupInfo info(Context context, String group) {
        List<GroupListing> listings = GroupInfo.list(context).stream()
                .filter(g -> g.groupId().equals(group))
                .toList();
        if (listings.isEmpty()) {
            throw Handler.gone(GroupInfo.resourceId(group));
        }
        GroupInfo info = GroupInfo.describe(context, listings).get(group);
        if (info == null) {
            throw Handler.gone(GroupInfo.resourceId(group));
        }
        return info;
    }

    @Override
    public Preview preview(Context context, ResourceId id, Operation operation, Scope scope) {
        if (!(operation instanceof Operation.Delete)) {
            throw unsupported(operation);
        }
        GroupInfo info = deletable(context, id);
        Attributes.Builder before = Attributes.builder()
                .putRaw(KafkaKinds.GROUP_STATE, info.state().toString())
                .putRaw(
                        KafkaKinds.MEMBERS,
                        info.members().stream().map(GroupInfo.Member::describe).toList());
        return new Preview(
                Attrs.diff(before.build(), Attributes.empty()),
                Set.of(),
                new Estimate(Count.exact(1), "{group}"),
                etag(context, id, operation, scope),
                EtagBasis.CONFIGURATION,
                PreconditionEnforcement.CHECKED_BEFORE);
    }

    @Override
    public String etag(Context context, ResourceId id, Operation operation, Scope scope) {
        GroupInfo info = info(context, id.name());
        return Etags.of(id.format(), info.state(), info.epoch(), info.members());
    }

    @Override
    public OperationResult execute(Context context, ResourceId id, Operation operation, Scope scope) {
        if (!(operation instanceof Operation.Delete)) {
            throw refusePurgeOrSeek(context, id, operation);
        }
        GroupInfo info = deletable(context, id);
        int timeout = context.await().timeoutMs();
        if (GroupType.SHARE.equals(info.type())) {
            context.await()
                    .get(context.admin()
                            .deleteShareGroups(List.of(id.name()), new DeleteShareGroupsOptions().timeoutMs(timeout))
                            .all());
        } else {
            context.await()
                    .get(context.admin()
                            .deleteConsumerGroups(
                                    List.of(id.name()), new DeleteConsumerGroupsOptions().timeoutMs(timeout))
                            .all());
        }
        return OperationResult.done();
    }

    /**
     * The group when it can be deleted. A group with members, or one that is rebalancing, is refused by name, and
     * those members are not removed. {@code disconnectConsumers} is ignored so a caller cannot empty the group first.
     */
    private GroupInfo deletable(Context context, ResourceId id) {
        GroupInfo listed = info(context, id.name());
        if (listed.foreign()) {
            // The cluster deletes any empty classic group, whatever protocol its members spoke.
            if (!GroupState.EMPTY.equals(listed.state())) {
                throw KafkaErrors.refused(
                        Status.FAILED_PRECONDITION,
                        ErrorReasons.HAS_CONSUMERS,
                        id + " is a group of the '" + listed.protocol() + "' protocol in state " + listed.state()
                                + "; only an empty one is deleted, and this driver does not remove its members.");
            }
            return listed;
        }
        GroupInfo info = manageable(context, id);
        if (GroupType.SHARE.equals(info.type())
                && !context.cluster()
                        .features(context.admin(), context.await())
                        .share()
                        .available()) {
            throw KafkaErrors.refused(
                    Status.FAILED_PRECONDITION,
                    ErrorReasons.NOT_SUPPORTED,
                    id + " is a share group. "
                            + context.cluster()
                                    .features(context.admin(), context.await())
                                    .share()
                                    .unavailableReason()
                                    .orElse("Share groups are not declared on this cluster."));
        }
        if (!info.members().isEmpty() || info.rebalancing()) {
            throw KafkaErrors.refused(
                    Status.FAILED_PRECONDITION,
                    ErrorReasons.HAS_CONSUMERS,
                    id + " has members"
                            + (info.rebalancing() ? " and is rebalancing" : "")
                            + ": "
                            + info.members().stream()
                                    .map(GroupInfo.Member::describe)
                                    .toList()
                            + ". This driver does not remove members in order to delete a group.");
        }
        return info;
    }

    /** The group, if the driver changes its offsets; a streams group is refused with why. */
    private GroupInfo manageable(Context context, ResourceId id) {
        GroupInfo info = info(context, id.name());
        if (!info.manageable()) {
            throw KafkaErrors.refused(
                    Status.UNIMPLEMENTED,
                    ErrorReasons.NOT_SUPPORTED,
                    id + " is a " + Groups.typeName(info.type()) + " group. " + info.readOnlyReason());
        }
        return info;
    }

    private BrokerException refusePurgeOrSeek(Context context, ResourceId id, Operation operation) {
        if (operation instanceof Operation.Purge || operation instanceof Operation.Seek) {
            GroupInfo info = info(context, id.name());
            return KafkaErrors.refused(
                    Status.UNIMPLEMENTED,
                    ErrorReasons.NOT_SUPPORTED,
                    info.manageable()
                            ? "Purge or seek a group's subscription to a topic, not the group: " + id
                                    + " reads several."
                            : id + " is a " + typeName(info.type()) + " group. " + info.readOnlyReason());
        }
        return unsupported(operation);
    }

    static void removeMembers(Context context, String group) {
        Needs.require(context, KafkaAccess.GROUP_MEMBER_REMOVAL);
        context.await()
                .get(context.admin()
                        .removeMembersFromConsumerGroup(
                                group,
                                new RemoveMembersFromConsumerGroupOptions()
                                        .timeoutMs(context.await().timeoutMs()))
                        .all());
    }
}
