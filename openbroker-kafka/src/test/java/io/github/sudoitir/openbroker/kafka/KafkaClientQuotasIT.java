package io.github.sudoitir.openbroker.kafka;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assumptions.assumeThat;

import io.github.sudoitir.openbroker.BrokerDrivers;
import io.github.sudoitir.openbroker.BrokerException;
import io.github.sudoitir.openbroker.ClusterConnection;
import io.github.sudoitir.openbroker.ErrorReasons;
import io.github.sudoitir.openbroker.Status;
import io.github.sudoitir.openbroker.access.Assessment;
import io.github.sudoitir.openbroker.kafka.quota.ClientQuota;
import io.github.sudoitir.openbroker.kafka.quota.ClientQuotas;
import io.github.sudoitir.openbroker.kafka.quota.QuotaEntity;
import io.github.sudoitir.openbroker.kafka.quota.QuotaEntity.Part;
import io.github.sudoitir.openbroker.kafka.quota.QuotaEntityType;
import io.github.sudoitir.openbroker.kafka.quota.QuotaFilter;
import io.github.sudoitir.openbroker.kafka.quota.QuotaPreview;
import io.github.sudoitir.openbroker.messaging.Count;
import io.github.sudoitir.openbroker.operation.Precondition;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Client quotas against a real cluster: reading them, previewing without writing, and applying on an etag. */
class KafkaClientQuotasIT {

    private static final String PRODUCE = "producer_byte_rate";
    private static final String CONSUME = "consumer_byte_rate";

    private static BrokerDrivers drivers;
    private static ClusterConnection connection;
    private static ClientQuotas quotas;

    @BeforeAll
    static void start() {
        drivers = BrokerDrivers.load();
        connection = Kafka.connect(drivers, KafkaTestCluster.shared());
        quotas = connection.unwrap(ClientQuotas.class).orElseThrow();
    }

    @AfterAll
    static void stop() {
        connection.close();
        drivers.close();
    }

    /**
     * An etag covers every quota of the cluster, and one broker still hears of the last test's removals when another
     * already has: a preview and an apply that ask different brokers then disagree. Each test starts once the quotas
     * have read the same for half a second, whichever broker answered.
     */
    @BeforeEach
    void everyBrokerHasHeardOfTheLastTest() throws InterruptedException {
        long limit = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        List<ClientQuota> last = quotas.list(QuotaFilter.all());
        long since = System.nanoTime();
        while (System.nanoTime() - since < Duration.ofMillis(500).toNanos()) {
            assertThat(System.nanoTime()).as("the quotas never settled").isLessThan(limit);
            Thread.sleep(10);
            List<ClientQuota> now = quotas.list(QuotaFilter.all());
            if (!now.equals(last)) {
                last = now;
                since = System.nanoTime();
            }
        }
    }

    private static QuotaEntity user(String name) {
        return QuotaEntity.of(Part.named(QuotaEntityType.USER, name));
    }

    private static Map<String, Optional<Double>> set(String key, double value) {
        return Map.of(key, Optional.of(value));
    }

    private static Optional<ClientQuota> find(QuotaEntity entity) {
        return quotas.list(QuotaFilter.all()).stream()
                .filter(quota -> quota.entity().equals(entity))
                .findFirst();
    }

    /** The entity's quota once the broker asked has caught up with the write: brokers serve metadata from their own copies. */
    private static Optional<ClientQuota> found(QuotaEntity entity, boolean present) {
        return Kafka.eventually(() -> find(entity), quota -> quota.isPresent() == present);
    }

    @Test
    void theClusterServesQuotas() {
        Assessment assessment = quotas.capability();
        assertThat(assessment.status()).isEqualTo(Assessment.Status.AVAILABLE);
        assertThat(connection.access().probe().of(ClientQuotas.CLIENT_QUOTAS).status())
                .isEqualTo(Assessment.Status.AVAILABLE);
    }

    @Test
    void aPreviewWritesNothingAndAnApplyOnItsEtagWritesAndReadsBack() {
        QuotaEntity entity = user(Kafka.unique("app"));
        QuotaPreview preview = quotas.preview(entity, set(PRODUCE, 1_000_000));

        assertThat(preview.valid()).isTrue();
        // A first cap where nothing limited the user is a tighter limit.
        assertThat(preview.lowers()).isTrue();
        assertThat(preview.preview().diff()).hasSize(1);
        assertThat(preview.preview().estimate().count()).isEqualTo(Count.exact(1));
        assertThat(find(entity)).isEmpty();

        ClientQuota written = quotas.apply(
                entity,
                set(PRODUCE, 1_000_000),
                Precondition.ifMatch(preview.preview().etag()));
        assertThat(written.limits()).containsEntry(PRODUCE, 1_000_000.0);
        assertThat(found(entity, true)).map(ClientQuota::limits).contains(Map.of(PRODUCE, 1_000_000.0));

        quotas.apply(entity, Map.of(PRODUCE, Optional.empty()), Precondition.none());
        assertThat(found(entity, false)).isEmpty();
    }

    @Test
    void loweringOrRemovingALimitIsFlaggedAndNamesTheEntitiesItHolds() {
        QuotaEntity user = user(Kafka.unique("lower"));
        QuotaEntity pair = QuotaEntity.of(
                Part.named(QuotaEntityType.USER, user.parts().get(0).name().orElseThrow()),
                Part.named(QuotaEntityType.CLIENT_ID, "loader"));
        quotas.apply(user, set(PRODUCE, 100.0), Precondition.none());
        quotas.apply(pair, set(CONSUME, 7.0), Precondition.none());
        try {
            QuotaPreview lower = quotas.preview(user, set(PRODUCE, 40.0));
            assertThat(lower.lowers()).isTrue();
            assertThat(lower.affected()).anySatisfy(change -> {
                assertThat(change.entity()).isEqualTo(user);
                assertThat(change.before()).contains(100.0);
                assertThat(change.after()).contains(40.0);
                assertThat(change.source()).contains(user);
            });
            assertThat(quotas.preview(user, Map.of(PRODUCE, Optional.empty())).lowers())
                    .isTrue();
            assertThat(quotas.preview(user, set(PRODUCE, 400.0)).lowers()).isFalse();
        } finally {
            quotas.apply(user, Map.of(PRODUCE, Optional.empty()), Precondition.none());
            quotas.apply(pair, Map.of(CONSUME, Optional.empty()), Precondition.none());
        }
    }

    @Test
    void aStaleEtagIsRefusedAndWritesNothing() {
        QuotaEntity entity = user(Kafka.unique("stale"));
        String etag = quotas.preview(entity, set(PRODUCE, 5.0)).preview().etag();
        QuotaEntity other = user(Kafka.unique("other"));
        quotas.apply(other, set(PRODUCE, 9.0), Precondition.none());
        assertThat(found(other, true)).isPresent();
        try {
            assertThatThrownBy(() -> quotas.apply(entity, set(PRODUCE, 5.0), Precondition.ifMatch(etag)))
                    .isInstanceOfSatisfying(BrokerException.class, e -> {
                        assertThat(e.status()).isEqualTo(Status.FAILED_PRECONDITION);
                        assertThat(e.info().reason()).isEqualTo(ErrorReasons.PRECONDITION_FAILED);
                    });
            assertThat(find(entity)).isEmpty();
        } finally {
            quotas.apply(other, Map.of(PRODUCE, Optional.empty()), Precondition.none());
        }
    }

    @Test
    void aDefaultGivesNoCountBecauseItsReachCannotBeListed() {
        QuotaEntity defaults = QuotaEntity.of(Part.defaultOf(QuotaEntityType.CLIENT_ID));
        QuotaPreview preview = quotas.preview(defaults, set(CONSUME, 2_000_000));
        assertThat(preview.preview().estimate().count()).isInstanceOf(Count.Unavailable.class);
        assertThat(find(defaults)).isEmpty();
    }

    @Test
    void anIpQuotaIsHeldByItsOwnRow() {
        assumeThat(quotas.capability().reason())
                .as("the brokers take IP quotas")
                .contains("IP quotas included");
        QuotaEntity ip = QuotaEntity.of(Part.named(QuotaEntityType.IP, "203.0.113.7"));
        quotas.apply(ip, set("connection_creation_rate", 5.0), Precondition.none());
        try {
            assertThat(quotas.list(QuotaFilter.of(QuotaEntityType.IP, "203.0.113.7")))
                    .extracting(ClientQuota::entity)
                    .containsExactly(ip);
        } finally {
            quotas.apply(ip, Map.of("connection_creation_rate", Optional.empty()), Precondition.none());
        }
    }

    @Test
    void aFilterListsOnlyTheEntitiesOfItsTypeAndName() {
        String name = Kafka.unique("listed");
        QuotaEntity entity = user(name);
        quotas.apply(entity, set(PRODUCE, 3.0), Precondition.none());
        try {
            List<QuotaEntity> byName = Kafka.eventually(
                    () -> quotas.list(QuotaFilter.of(QuotaEntityType.USER, name)).stream()
                            .map(ClientQuota::entity)
                            .toList(),
                    list -> !list.isEmpty());
            assertThat(byName).containsExactly(entity);
            assertThat(quotas.list(QuotaFilter.of(QuotaEntityType.CLIENT_ID)))
                    .noneMatch(quota -> quota.entity().equals(entity));
        } finally {
            quotas.apply(entity, Map.of(PRODUCE, Optional.empty()), Precondition.none());
        }
    }

    @Test
    void aChangeThatSetsNothingIsRefused() {
        assertThatThrownBy(() -> quotas.preview(user("x"), Map.of()))
                .isInstanceOfSatisfying(
                        BrokerException.class, e -> assertThat(e.status()).isEqualTo(Status.INVALID_ARGUMENT));
    }
}
