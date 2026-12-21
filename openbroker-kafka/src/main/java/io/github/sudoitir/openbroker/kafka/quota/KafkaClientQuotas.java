package io.github.sudoitir.openbroker.kafka.quota;

import io.github.sudoitir.openbroker.BrokerException;
import io.github.sudoitir.openbroker.Deadline;
import io.github.sudoitir.openbroker.ErrorReasons;
import io.github.sudoitir.openbroker.Status;
import io.github.sudoitir.openbroker.access.Assessment;
import io.github.sudoitir.openbroker.kafka.admin.Await;
import io.github.sudoitir.openbroker.kafka.admin.KafkaCluster;
import io.github.sudoitir.openbroker.kafka.admin.KafkaErrors;
import io.github.sudoitir.openbroker.kafka.admin.KafkaErrors.Call;
import io.github.sudoitir.openbroker.messaging.Count;
import io.github.sudoitir.openbroker.operation.AttributeChange;
import io.github.sudoitir.openbroker.operation.Estimate;
import io.github.sudoitir.openbroker.operation.EtagBasis;
import io.github.sudoitir.openbroker.operation.Precondition;
import io.github.sudoitir.openbroker.operation.PreconditionEnforcement;
import io.github.sudoitir.openbroker.operation.Preview;
import io.github.sudoitir.openbroker.support.Deadlines;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AlterClientQuotasOptions;
import org.apache.kafka.clients.admin.DescribeClientQuotasOptions;
import org.apache.kafka.common.quota.ClientQuotaAlteration;
import org.apache.kafka.common.quota.ClientQuotaEntity;
import org.apache.kafka.common.quota.ClientQuotaFilter;
import org.apache.kafka.common.quota.ClientQuotaFilterComponent;

/** Client quotas through the Admin API. A preview asks the cluster to validate the change and writes nothing. */
public final class KafkaClientQuotas implements ClientQuotas {

    private static final String DEFAULT_REACH =
            "A default also covers every entity without a quota of its own, and the cluster cannot list those.";
    private static final long SETTLE_MILLIS = 5_000;
    private static final long POLL_MILLIS = 100;
    private static final int SETTLED_READS = 5;

    private final KafkaCluster cluster;

    public KafkaClientQuotas(KafkaCluster cluster) {
        this.cluster = cluster;
    }

    @Override
    public Assessment capability() {
        return cluster.clientQuotas();
    }

    @Override
    public List<ClientQuota> list(QuotaFilter filter) {
        Objects.requireNonNull(filter, "filter");
        Deadline deadline = Deadlines.current(cluster.options());
        Map<QuotaEntity, Map<String, Double>> rows = cluster.call(
                "quotas.list",
                Optional.empty(),
                deadline,
                (admin, await) -> describe(admin, await, kafkaFilter(filter)));
        return rows.entrySet().stream()
                .filter(row -> matches(filter, row.getKey()))
                .sorted(Comparator.comparing(row -> row.getKey().label()))
                .map(row -> new ClientQuota(row.getKey(), row.getValue()))
                .toList();
    }

    @Override
    public QuotaPreview preview(QuotaEntity entity, Map<String, Optional<Double>> change) {
        Objects.requireNonNull(entity, "entity");
        checked(change);
        Deadline deadline = Deadlines.current(cluster.options());
        return cluster.call("quotas.preview", Optional.empty(), deadline, (admin, await) -> {
            Map<QuotaEntity, Map<String, Double>> rows = describe(admin, await, ClientQuotaFilter.all());
            List<String> errors = new ArrayList<>();
            try {
                await.get(
                        admin.alterClientQuotas(
                                        List.of(alteration(entity, change)),
                                        new AlterClientQuotasOptions()
                                                .validateOnly(true)
                                                .timeoutMs(await.timeoutMs()))
                                .all(),
                        Call.ALTER_CLIENT_QUOTAS);
            } catch (BrokerException e) {
                if (e.status() != Status.INVALID_ARGUMENT) {
                    throw e;
                }
                errors.add(e.getMessage());
            }
            return previewOf(rows, entity, change, errors);
        });
    }

    @Override
    public ClientQuota apply(QuotaEntity entity, Map<String, Optional<Double>> change, Precondition condition) {
        Objects.requireNonNull(entity, "entity");
        Objects.requireNonNull(condition, "condition");
        checked(change);
        Deadline deadline = Deadlines.current(cluster.options());
        return cluster.call("quotas.apply", Optional.empty(), deadline, (admin, await) -> {
            Map<QuotaEntity, Map<String, Double>> rows = describe(admin, await, ClientQuotaFilter.all());
            if (condition instanceof Precondition.IfMatch(var given) && !given.equals(QuotaEtags.of(rows))) {
                throw KafkaErrors.refused(
                        Status.FAILED_PRECONDITION,
                        ErrorReasons.PRECONDITION_FAILED,
                        "The client quotas changed since the preview.");
            }
            await.get(
                    admin.alterClientQuotas(
                                    List.of(alteration(entity, change)),
                                    new AlterClientQuotasOptions().timeoutMs(await.timeoutMs()))
                            .all(),
                    Call.ALTER_CLIENT_QUOTAS);
            Map<String, Double> expected =
                    QuotaPrecedence.apply(rows, entity, change).getOrDefault(entity, Map.of());
            return new ClientQuota(entity, settled(admin, await, deadline, entity, expected));
        });
    }

    /**
     * The entity's limits once they read as {@code expected}, or as they read after a few seconds. Each read goes to a
     * broker the client picks, and one broker trails another by a moment, so several reads in a row must agree: the
     * caller's next preview may be answered by the last one to hear of the change.
     */
    private Map<String, Double> settled(
            Admin admin, Await await, Deadline deadline, QuotaEntity entity, Map<String, Double> expected) {
        long until = System.nanoTime() + SETTLE_MILLIS * 1_000_000;
        Map<String, Double> read =
                describe(admin, await, ClientQuotaFilter.all()).getOrDefault(entity, Map.of());
        int agreed = read.equals(expected) ? 1 : 0;
        while (agreed < SETTLED_READS
                && System.nanoTime() < until
                && !deadline.expired(cluster.options().clock())) {
            if (agreed > 0) {
                read = describe(admin, await, ClientQuotaFilter.all()).getOrDefault(entity, Map.of());
                agreed = read.equals(expected) ? agreed + 1 : 0;
                continue;
            }
            try {
                Thread.sleep(POLL_MILLIS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw Deadlines.cancelled(KafkaCluster.CLUSTER, e);
            }
            read = describe(admin, await, ClientQuotaFilter.all()).getOrDefault(entity, Map.of());
            agreed = read.equals(expected) ? 1 : 0;
        }
        return read;
    }

    private static QuotaPreview previewOf(
            Map<QuotaEntity, Map<String, Double>> rows,
            QuotaEntity entity,
            Map<String, Optional<Double>> change,
            List<String> errors) {
        Map<String, Double> now = rows.getOrDefault(entity, Map.of());
        Map<String, Double> after = QuotaPrecedence.apply(rows, entity, change).getOrDefault(entity, Map.of());
        List<AttributeChange> diff = new ArrayList<>();
        for (String key : new TreeMap<>(change).keySet()) {
            Optional<Double> before = Optional.ofNullable(now.get(key));
            Optional<Double> next = Optional.ofNullable(after.get(key));
            if (before.equals(next)) {
                continue;
            }
            diff.add(new AttributeChange(key, before.map(Object.class::cast), next.map(Object.class::cast)));
        }
        boolean lowers = QuotaPrecedence.lowers(rows, entity, change);
        List<EffectiveQuotaChange> affected = QuotaPrecedence.affected(rows, entity, change);
        Set<QuotaEntity> reached = new HashSet<>();
        affected.forEach(item -> reached.add(item.entity()));
        Count count = entity.touchesDefault() ? Count.unavailable(DEFAULT_REACH) : Count.exact(reached.size());
        Preview preview = new Preview(
                diff,
                Set.of(),
                new Estimate(count, "entity"),
                QuotaEtags.of(rows),
                EtagBasis.CONFIGURATION,
                PreconditionEnforcement.CHECKED_BEFORE);
        return new QuotaPreview(preview, affected, errors, errors.isEmpty(), lowers);
    }

    private static Map<QuotaEntity, Map<String, Double>> describe(Admin admin, Await await, ClientQuotaFilter filter) {
        Map<ClientQuotaEntity, Map<String, Double>> described = await.get(
                admin.describeClientQuotas(filter, new DescribeClientQuotasOptions().timeoutMs(await.timeoutMs()))
                        .entities(),
                Call.DESCRIBE_CLIENT_QUOTAS);
        Map<QuotaEntity, Map<String, Double>> out = new HashMap<>();
        described.forEach((entity, limits) -> out.put(fromKafka(entity), new HashMap<>(limits)));
        return out;
    }

    private static ClientQuotaFilter kafkaFilter(QuotaFilter filter) {
        if (filter.type().isEmpty()) {
            return ClientQuotaFilter.all();
        }
        String type = filter.type().get().kafkaName();
        ClientQuotaFilterComponent component = filter.name()
                .map(name -> ClientQuotaFilterComponent.ofEntity(type, name))
                .orElseGet(() -> ClientQuotaFilterComponent.ofEntityType(type));
        return ClientQuotaFilter.contains(List.of(component));
    }

    private static boolean matches(QuotaFilter filter, QuotaEntity entity) {
        return filter.type().map(type -> entity.part(type).isPresent()).orElse(true)
                && filter.name()
                        .map(name -> entity.parts().stream()
                                .anyMatch(
                                        part -> part.name().filter(name::equals).isPresent()))
                        .orElse(true);
    }

    private static ClientQuotaAlteration alteration(QuotaEntity entity, Map<String, Optional<Double>> change) {
        Map<String, String> entries = new HashMap<>();
        for (QuotaEntity.Part part : entity.parts()) {
            entries.put(part.type().kafkaName(), part.name().orElse(null));
        }
        Collection<ClientQuotaAlteration.Op> ops = new ArrayList<>();
        change.forEach((key, value) -> ops.add(new ClientQuotaAlteration.Op(key, value.orElse(null))));
        return new ClientQuotaAlteration(new ClientQuotaEntity(entries), ops);
    }

    private static QuotaEntity fromKafka(ClientQuotaEntity entity) {
        List<QuotaEntity.Part> parts = new ArrayList<>();
        entity.entries()
                .forEach((type, name) ->
                        parts.add(new QuotaEntity.Part(QuotaEntityType.ofKafka(type), Optional.ofNullable(name))));
        return new QuotaEntity(parts);
    }

    private static void checked(Map<String, Optional<Double>> change) {
        Objects.requireNonNull(change, "change");
        if (change.isEmpty()) {
            throw KafkaErrors.refused(
                    Status.INVALID_ARGUMENT,
                    ErrorReasons.INVALID_ARGUMENT,
                    "A quota change sets or removes at least one limit.");
        }
        change.forEach((key, value) -> {
            if (key.isBlank()) {
                throw KafkaErrors.refused(Status.INVALID_ARGUMENT, ErrorReasons.INVALID_ARGUMENT, "A limit has a key.");
            }
            if (value.isPresent() && (value.get().isNaN() || value.get().isInfinite())) {
                throw KafkaErrors.refused(
                        Status.INVALID_ARGUMENT,
                        ErrorReasons.INVALID_ARGUMENT,
                        "The limit " + key + " is not a number.");
            }
        });
    }
}
