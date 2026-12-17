package io.github.sudoitir.openbroker.kafka.quota;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.sudoitir.openbroker.kafka.quota.QuotaEntity.Part;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.Test;

class QuotaPrecedenceTest {

    private static final String PRODUCE = "producer_byte_rate";
    private static final String CONSUME = "consumer_byte_rate";

    private static QuotaEntity user(String name) {
        return QuotaEntity.of(Part.named(QuotaEntityType.USER, name));
    }

    private static QuotaEntity defaultUser() {
        return QuotaEntity.of(Part.defaultOf(QuotaEntityType.USER));
    }

    private static QuotaEntity client(String name) {
        return QuotaEntity.of(Part.named(QuotaEntityType.CLIENT_ID, name));
    }

    private static QuotaEntity defaultClient() {
        return QuotaEntity.of(Part.defaultOf(QuotaEntityType.CLIENT_ID));
    }

    private static QuotaEntity pair(String user, String client) {
        return QuotaEntity.of(Part.named(QuotaEntityType.USER, user), Part.named(QuotaEntityType.CLIENT_ID, client));
    }

    private static Map<QuotaEntity, Map<String, Double>> rows(Object... pairs) {
        Map<QuotaEntity, Map<String, Double>> out = new HashMap<>();
        for (int i = 0; i < pairs.length; i += 2) {
            @SuppressWarnings("unchecked")
            Map<String, Double> limits = (Map<String, Double>) pairs[i + 1];
            out.put((QuotaEntity) pairs[i], limits);
        }
        return out;
    }

    @Test
    void entityPartsAreKeptInOneOrder() {
        QuotaEntity a =
                QuotaEntity.of(Part.named(QuotaEntityType.CLIENT_ID, "c"), Part.named(QuotaEntityType.USER, "u"));
        assertThat(a).isEqualTo(pair("u", "c"));
        assertThat(a.label()).isEqualTo("user u, client-id c");
        assertThat(defaultUser().label()).isEqualTo("default user");
    }

    @Test
    void candidatesRunFromTheMostSpecificRowToTheLeast() {
        assertThat(QuotaPrecedence.candidates(pair("app", "loader")))
                .containsExactly(
                        pair("app", "loader"),
                        QuotaEntity.of(
                                Part.named(QuotaEntityType.USER, "app"), Part.defaultOf(QuotaEntityType.CLIENT_ID)),
                        user("app"),
                        QuotaEntity.of(
                                Part.defaultOf(QuotaEntityType.USER), Part.named(QuotaEntityType.CLIENT_ID, "loader")),
                        QuotaEntity.of(Part.defaultOf(QuotaEntityType.USER), Part.defaultOf(QuotaEntityType.CLIENT_ID)),
                        defaultUser(),
                        client("loader"),
                        defaultClient());
    }

    @Test
    void theMostSpecificRowThatSetsTheKeyWins() {
        Map<QuotaEntity, Map<String, Double>> rows = rows(
                pair("app", "loader"), Map.of(PRODUCE, 1.0),
                user("app"), Map.of(PRODUCE, 2.0, CONSUME, 3.0),
                defaultUser(), Map.of(PRODUCE, 4.0, CONSUME, 5.0),
                client("loader"), Map.of(PRODUCE, 6.0),
                defaultClient(), Map.of(PRODUCE, 7.0, CONSUME, 8.0));
        assertThat(QuotaPrecedence.effective(rows, pair("app", "loader"), PRODUCE))
                .contains(new QuotaPrecedence.Resolved(1.0, pair("app", "loader")));
        // The pair row says nothing of consume, so the next row that does is the user's.
        assertThat(QuotaPrecedence.effective(rows, pair("app", "loader"), CONSUME))
                .contains(new QuotaPrecedence.Resolved(3.0, user("app")));
        assertThat(QuotaPrecedence.effective(rows, user("other"), CONSUME))
                .contains(new QuotaPrecedence.Resolved(5.0, defaultUser()));
        assertThat(QuotaPrecedence.effective(rows, client("loader"), PRODUCE))
                .contains(new QuotaPrecedence.Resolved(6.0, client("loader")));
        assertThat(QuotaPrecedence.effective(rows, client("x"), CONSUME))
                .contains(new QuotaPrecedence.Resolved(8.0, defaultClient()));
        assertThat(QuotaPrecedence.effective(rows, user("app"), "request_percentage"))
                .isEmpty();
    }

    @Test
    void anIpQuotaFallsBackToTheDefaultIp() {
        QuotaEntity ip = QuotaEntity.of(Part.named(QuotaEntityType.IP, "10.0.0.1"));
        QuotaEntity any = QuotaEntity.of(Part.defaultOf(QuotaEntityType.IP));
        Map<QuotaEntity, Map<String, Double>> rows = rows(any, Map.of("connection_creation_rate", 9.0));
        assertThat(QuotaPrecedence.effective(rows, ip, "connection_creation_rate"))
                .contains(new QuotaPrecedence.Resolved(9.0, any));
    }

    @Test
    void loweringAUserChangesTheRowsItHoldsAndNotThoseWithTheirOwnLimit() {
        Map<QuotaEntity, Map<String, Double>> rows = rows(
                user("app"), Map.of(PRODUCE, 100.0),
                pair("app", "loader"), Map.of(PRODUCE, 10.0),
                pair("app", "sync"), Map.of(CONSUME, 1.0),
                user("batch"), Map.of(PRODUCE, 50.0));
        List<EffectiveQuotaChange> affected =
                QuotaPrecedence.affected(rows, user("app"), Map.of(PRODUCE, Optional.of(60.0)));
        assertThat(affected)
                .containsExactlyInAnyOrder(
                        new EffectiveQuotaChange(
                                pair("app", "sync"),
                                PRODUCE,
                                Optional.of(100.0),
                                Optional.of(60.0),
                                Optional.of(user("app"))),
                        new EffectiveQuotaChange(
                                user("app"), PRODUCE, Optional.of(100.0), Optional.of(60.0), Optional.of(user("app"))));
    }

    @Test
    void removingTheLastLimitLeavesTheKeyUnlimited() {
        Map<QuotaEntity, Map<String, Double>> rows = rows(user("app"), Map.of(PRODUCE, 100.0));
        assertThat(QuotaPrecedence.affected(rows, user("app"), Map.of(PRODUCE, Optional.empty())))
                .containsExactly(new EffectiveQuotaChange(
                        user("app"), PRODUCE, Optional.of(100.0), Optional.empty(), Optional.empty()));
    }

    @Test
    void aDefaultReachesEveryListedRowItHolds() {
        Map<QuotaEntity, Map<String, Double>> rows = rows(
                user("app"), Map.of(CONSUME, 1.0),
                user("batch"), Map.of(PRODUCE, 5.0));
        List<EffectiveQuotaChange> affected =
                QuotaPrecedence.affected(rows, defaultUser(), Map.of(PRODUCE, Optional.of(20.0)));
        assertThat(affected).extracting(EffectiveQuotaChange::entity).containsExactly(defaultUser(), user("app"));
    }

    @Test
    void anUnchangedValueAffectsNothing() {
        Map<QuotaEntity, Map<String, Double>> rows = rows(user("app"), Map.of(PRODUCE, 100.0));
        assertThat(QuotaPrecedence.affected(rows, user("app"), Map.of(PRODUCE, Optional.of(100.0))))
                .isEmpty();
    }

    @Test
    void aUserCappedBelowItsDefaultLowersEvenWithNoRowOfItsOwn() {
        Map<QuotaEntity, Map<String, Double>> rows = rows(defaultUser(), Map.of(PRODUCE, 1e7));
        assertThat(QuotaPrecedence.lowers(rows, user("app"), Map.of(PRODUCE, Optional.of(1e6))))
                .isTrue();
        assertThat(QuotaPrecedence.lowers(rows, user("app"), Map.of(PRODUCE, Optional.of(2e7))))
                .isFalse();
    }

    @Test
    void cappingAUserThatHadNoLimitLowers() {
        assertThat(QuotaPrecedence.lowers(rows(), user("app"), Map.of(PRODUCE, Optional.of(1e6))))
                .isTrue();
    }

    @Test
    void removingTheOnlyLimitLowersAndRemovingOneBelowADefaultThatIsHigherDoesNot() {
        Map<QuotaEntity, Map<String, Double>> own = rows(user("app"), Map.of(PRODUCE, 100.0));
        assertThat(QuotaPrecedence.lowers(own, user("app"), Map.of(PRODUCE, Optional.empty())))
                .isTrue();
        Map<QuotaEntity, Map<String, Double>> withDefault =
                rows(user("app"), Map.of(PRODUCE, 100.0), defaultUser(), Map.of(PRODUCE, 500.0));
        assertThat(QuotaPrecedence.lowers(withDefault, user("app"), Map.of(PRODUCE, Optional.empty())))
                .isFalse();
    }
}
