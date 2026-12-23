package io.github.sudoitir.openbroker.kafka.admin;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.sudoitir.openbroker.access.Assessment;
import io.github.sudoitir.openbroker.access.Assessment.Status;
import io.github.sudoitir.openbroker.access.Capability;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import org.apache.kafka.common.acl.AclOperation;
import org.junit.jupiter.api.Test;

/** A right is refused only when the brokers said so; what they did not say is unknown. */
class ClusterRightsTest {

    @Test
    void eachMissingRightIsNamedWithTheCommandThatGrantsIt() {
        Map<Capability, Assessment> rights = ClusterRights.assess(
                Optional.of(Set.of(AclOperation.DESCRIBE, AclOperation.DESCRIBE_CONFIGS, AclOperation.CREATE)));

        assertThat(rights.get(KafkaAccess.DESCRIBE_CLUSTER).status()).isEqualTo(Status.AVAILABLE);
        assertThat(rights.get(KafkaAccess.DESCRIBE_CLUSTER_CONFIGS).status()).isEqualTo(Status.AVAILABLE);
        assertThat(rights.get(KafkaAccess.CREATE_ANY_TOPIC).status()).isEqualTo(Status.AVAILABLE);
        Assessment settings = rights.get(KafkaAccess.ALTER_CLUSTER_CONFIGS);
        assertThat(settings.status()).isEqualTo(Status.UNAVAILABLE);
        assertThat(settings.reason()).startsWith("The account may not change broker settings");
        assertThat(settings.remedy().orElseThrow().snippet()).contains("--operation AlterConfigs --cluster");
        assertThat(rights.get(KafkaAccess.ALTER_CLUSTER).remedy().orElseThrow().snippet())
                .contains("--operation Alter --cluster");
    }

    @Test
    void withoutCreateOnTheClusterATopicRuleMayStillAllowIt() {
        Assessment create =
                ClusterRights.assess(Optional.of(Set.of(AclOperation.DESCRIBE))).get(KafkaAccess.CREATE_ANY_TOPIC);

        assertThat(create.status()).isEqualTo(Status.UNKNOWN);
        assertThat(create.reason()).contains("a rule on topic names may still");
        assertThat(create.remedy().orElseThrow().snippet()).contains("--operation Create --cluster");
    }

    @Test
    void withoutDescribeOnlyDescribeIsRefusedAndTheRestIsUnknown() {
        Map<Capability, Assessment> rights = ClusterRights.assess(Optional.of(Set.of()));

        assertThat(rights.remove(KafkaAccess.DESCRIBE_CLUSTER).status()).isEqualTo(Status.UNAVAILABLE);
        assertThat(rights.values()).hasSize(4).allMatch(a -> a.status() == Status.UNKNOWN);
    }

    @Test
    void brokersThatReportNoRightsLeaveThemAllUnknown() {
        assertThat(ClusterRights.assess(Optional.empty()).values())
                .hasSize(5)
                .allMatch(a -> a.status() == Status.UNKNOWN);
    }
}
