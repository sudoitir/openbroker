package io.github.sudoitir.openbroker.kafka.admin;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.sudoitir.openbroker.access.Assessment;
import io.github.sudoitir.openbroker.access.Capability;
import java.util.Map;
import org.junit.jupiter.api.Test;

/** Presence of a version-dependent capability comes from the API versions every broker serves (ADR-0051). */
class ApiRequirementsTest {

    private static ApiVersions.Keys keys(Map<Integer, Integer> newest) {
        Map<Short, Integer> table = new java.util.TreeMap<>();
        newest.forEach((key, version) -> table.put(key.shortValue(), version));
        return new ApiVersions.Keys(table);
    }

    private static Assessment of(Capability capability, ClusterApis table) {
        return ApiRequirements.assess(table).get(capability);
    }

    @Test
    void aCapabilityTheEveryBrokerServesIsAvailable() {
        ClusterApis table = new ClusterApis(keys(Map.of(44, 1, 43, 0)), 3, 0, false);

        assertThat(of(KafkaAccess.BROKER_CONFIG_WRITE, table).status()).isEqualTo(Assessment.Status.AVAILABLE);
        assertThat(of(KafkaAccess.PREFERRED_ELECTION, table).status()).isEqualTo(Assessment.Status.AVAILABLE);
    }

    @Test
    void aMissingKeyIsUnavailableWithItsCauseTheReleaseAndTheRemedy() {
        ClusterApis table = new ClusterApis(keys(Map.of(0, 7, 1, 10)), 1, 0, false);

        Assessment write = of(KafkaAccess.BROKER_CONFIG_WRITE, table);

        assertThat(write.status()).isEqualTo(Assessment.Status.UNAVAILABLE);
        assertThat(write.cause()).contains(Assessment.Cause.VERSION);
        assertThat(write.reason()).contains("Kafka 2.3 or later").contains("IncrementalAlterConfigs");
        assertThat(write.remedy())
                .hasValueSatisfying(remedy -> assertThat(remedy.text()).contains("Kafka 2.3"));
    }

    @Test
    void aKeyServedAtTooOldAVersionIsUnavailableAndNamesTheVersionServed() {
        // LeaveGroup with member ids is version 3 (Kafka 2.4).
        ClusterApis table = new ClusterApis(keys(Map.of(13, 2)), 1, 0, false);

        Assessment removal = of(KafkaAccess.GROUP_MEMBER_REMOVAL, table);

        assertThat(removal.status()).isEqualTo(Assessment.Status.UNAVAILABLE);
        assertThat(removal.reason()).contains("only up to version 2");
    }

    @Test
    void aBrokerThatDidNotAnswerMakesWhatTheOthersServeUnknownNotAvailable() {
        ClusterApis table = new ClusterApis(keys(Map.of(44, 1)), 2, 1, false);

        assertThat(of(KafkaAccess.BROKER_CONFIG_WRITE, table).status()).isEqualTo(Assessment.Status.UNKNOWN);
    }

    @Test
    void aBrokerThatAnsweredWithoutTheKeyMakesItUnavailableWhateverTheSilentOnesSay() {
        ClusterApis table = new ClusterApis(keys(Map.of(0, 7)), 1, 2, false);

        assertThat(of(KafkaAccess.BROKER_CONFIG_WRITE, table).status()).isEqualTo(Assessment.Status.UNAVAILABLE);
    }

    @Test
    void aClusterLargerThanOneTableAsksIsNotCompleteAndSaysSo() {
        ClusterApis table = new ClusterApis(keys(Map.of(44, 1)), ApiVersions.MAX_BROKERS, 0, true);

        assertThat(table.complete()).isFalse();
        assertThat(of(KafkaAccess.BROKER_CONFIG_WRITE, table).status()).isEqualTo(Assessment.Status.UNKNOWN);
    }

    @Test
    void whenNoBrokerAnsweredNothingIsAssessed() {
        ClusterApis table = new ClusterApis(keys(Map.of()), 0, 3, false);

        ApiRequirements.assess(table)
                .values()
                .forEach(a -> assertThat(a.status()).isEqualTo(Assessment.Status.UNKNOWN));
    }
}
