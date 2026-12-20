package io.github.sudoitir.openbroker.kafka.admin;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.sudoitir.openbroker.BrokerException;
import io.github.sudoitir.openbroker.Dispatch;
import io.github.sudoitir.openbroker.ErrorReasons;
import io.github.sudoitir.openbroker.Status;
import java.util.List;
import java.util.stream.Stream;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.common.errors.ClusterAuthorizationException;
import org.apache.kafka.common.errors.GroupAuthorizationException;
import org.apache.kafka.common.errors.NotLeaderOrFollowerException;
import org.apache.kafka.common.errors.SaslAuthenticationException;
import org.apache.kafka.common.errors.SecurityDisabledException;
import org.apache.kafka.common.errors.SslAuthenticationException;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.errors.TopicDeletionDisabledException;
import org.apache.kafka.common.errors.TopicExistsException;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;
import org.junit.jupiter.api.Test;

class KafkaErrorsTest {

    @Test
    void aWriteTheClusterCouldNotTakeIsUnavailableAndInDoubt() {
        BrokerException e = KafkaErrors.of(new NotLeaderOrFollowerException("moved"), null);

        assertThat(e.status()).isEqualTo(Status.UNAVAILABLE);
        assertThat(e.reason()).isEqualTo(ErrorReasons.UNREACHABLE);
        assertThat(e.dispatch()).isEqualTo(Dispatch.IN_DOUBT);
    }

    @Test
    void rejectedCredentialsAreUnauthenticatedAndNeverSent() {
        BrokerException e = KafkaErrors.of(new SaslAuthenticationException("bad"), null);

        assertThat(e.status()).isEqualTo(Status.UNAUTHENTICATED);
        assertThat(e.reason()).isEqualTo(ErrorReasons.CREDENTIALS_REJECTED);
        assertThat(e.dispatch()).isEqualTo(Dispatch.NOT_SENT);
    }

    @Test
    void aTlsFailureIsNotACredentialFailure() {
        assertThat(KafkaErrors.of(new SslAuthenticationException("handshake"), null)
                        .reason())
                .isEqualTo(ErrorReasons.TLS_HANDSHAKE_FAILED);
    }

    @Test
    void anAuthorizationFailureIsPermissionDenied() {
        BrokerException e = KafkaErrors.of(new GroupAuthorizationException("no"), null);

        assertThat(e.status()).isEqualTo(Status.PERMISSION_DENIED);
        assertThat(e.reason()).isEqualTo(ErrorReasons.NOT_AUTHORIZED);
    }

    @Test
    void missingAndExistingResourcesMapToTheirReasons() {
        assertThat(KafkaErrors.of(new UnknownTopicOrPartitionException("t"), null)
                        .reason())
                .isEqualTo(ErrorReasons.RESOURCE_GONE);
        assertThat(KafkaErrors.of(new TopicExistsException("t"), null).status()).isEqualTo(Status.ALREADY_EXISTS);
    }

    @Test
    void aClusterWithoutAnAuthorizerSaysSoInsteadOfAnUnexpectedAnswer() {
        BrokerException e = KafkaErrors.of(new SecurityDisabledException("no authorizer"), null);

        assertThat(e.status()).isEqualTo(Status.FAILED_PRECONDITION);
        assertThat(e.reason()).isEqualTo(ErrorReasons.NOT_SUPPORTED);
        assertThat(e.getMessage()).contains("authorizer.class.name");
    }

    @Test
    void disabledTopicDeletionIsAPreconditionThatNamesTheSetting() {
        BrokerException e = KafkaErrors.of(new TopicDeletionDisabledException("off"), null);

        assertThat(e.status()).isEqualTo(Status.FAILED_PRECONDITION);
        assertThat(e.getMessage()).contains("delete.topic.enable");
    }

    @Test
    void anUnmappedKafkaErrorNamesItsClassSoItCanBeFoundInTheDocs() {
        BrokerException e = KafkaErrors.of(new KafkaException("weird"), null);

        assertThat(e.reason()).isEqualTo(ErrorReasons.UNEXPECTED_SYSTEM);
        assertThat(e.getMessage()).contains("KafkaException", "weird");
    }

    @Test
    void aTimeoutIsUnreachableAndInDoubt() {
        BrokerException e = KafkaErrors.of(new TimeoutException("slow"), null);

        assertThat(e.status()).isEqualTo(Status.UNAVAILABLE);
        assertThat(e.dispatch()).isEqualTo(Dispatch.IN_DOUBT);
    }

    @Test
    void aConfigurationErrorQuotesNothingOfTheSettings() {
        BrokerException e = KafkaErrors.of(new ConfigException("sasl.jaas.config", "password=hunter2"), null);

        assertThat(e.status()).isEqualTo(Status.INVALID_ARGUMENT);
        assertThat(e.getMessage()).doesNotContain("hunter2");
        assertThat(e.getCause()).isNull();
        assertThat(e.info().metadata()).isEmpty();
    }

    @Test
    void aRefusedCallNamesItsApiItsOperationAndItsResource() {
        BrokerException e = KafkaErrors.of(
                new ClusterAuthorizationException("Cluster authorization failed."),
                null,
                KafkaErrors.Call.DESCRIBE_LOG_DIRS);

        assertThat(e.status()).isEqualTo(Status.PERMISSION_DENIED);
        assertThat(e.reason()).isEqualTo(ErrorReasons.NOT_AUTHORIZED);
        assertThat(e.getMessage())
                .isEqualTo("The account may not describeLogDirs: Kafka needs the Describe operation on the cluster"
                        + " resource for it");
        assertThat(e.info().metadata())
                .containsEntry(KafkaErrors.API, "describeLogDirs")
                .containsEntry(KafkaErrors.ACL_OPERATION, "DESCRIBE")
                .containsEntry(KafkaErrors.ACL_RESOURCE, "CLUSTER");
    }

    @Test
    void everyCallOfTheTableNamesItsAclInWords() {
        assertThat(callTexts())
                .containsExactly(
                        "describeAcls: Describe cluster",
                        "createAcls: Alter cluster",
                        "deleteAcls: Alter cluster",
                        "describeLogDirs: Describe cluster",
                        "listPartitionReassignments: Describe cluster",
                        "alterPartitionReassignments: Alter cluster",
                        "electLeaders: Alter cluster",
                        "describeConfigs: Describe configs cluster",
                        "incrementalAlterConfigs: Alter configs cluster",
                        "describeClientQuotas: Describe configs cluster",
                        "alterClientQuotas: Alter configs cluster",
                        "describeMetadataQuorum: Describe cluster");
        assertThat(KafkaErrors.Call.DESCRIBE_CONFIGS.permission())
                .isEqualTo("Describe configs on the cluster resource");
    }

    @Test
    void anUnknownCallGuessesNoOperation() {
        BrokerException e = KafkaErrors.of(new ClusterAuthorizationException("no"), null);

        assertThat(e.getMessage()).startsWith("The account is not authorized for this cluster-level operation");
        assertThat(e.getMessage()).doesNotContain("Describe or Alter");
        assertThat(e.info().metadata()).doesNotContainKeys(KafkaErrors.API, KafkaErrors.ACL_OPERATION);
    }

    private static List<String> callTexts() {
        return Stream.of(
                        KafkaErrors.Call.DESCRIBE_ACLS,
                        KafkaErrors.Call.CREATE_ACLS,
                        KafkaErrors.Call.DELETE_ACLS,
                        KafkaErrors.Call.DESCRIBE_LOG_DIRS,
                        KafkaErrors.Call.LIST_PARTITION_REASSIGNMENTS,
                        KafkaErrors.Call.ALTER_PARTITION_REASSIGNMENTS,
                        KafkaErrors.Call.ELECT_LEADERS,
                        KafkaErrors.Call.DESCRIBE_CONFIGS,
                        KafkaErrors.Call.INCREMENTAL_ALTER_CONFIGS,
                        KafkaErrors.Call.DESCRIBE_CLIENT_QUOTAS,
                        KafkaErrors.Call.ALTER_CLIENT_QUOTAS,
                        KafkaErrors.Call.DESCRIBE_METADATA_QUORUM)
                .map(c -> c.api() + ": " + c.permission().replace(" on the", "").replace(" resource", ""))
                .toList();
    }

    @Test
    void aClientThatCouldNotBeBuiltForWantOfAResolvableServerIsUnreachableByName() {
        KafkaException built = new KafkaException(
                "Failed to create new KafkaAdminClient",
                new ConfigException("No resolvable bootstrap urls given in bootstrap.servers"));

        BrokerException e = KafkaErrors.of(built, null);

        assertThat(e.status()).isEqualTo(Status.UNAVAILABLE);
        assertThat(e.reason()).isEqualTo(ErrorReasons.UNREACHABLE);
        assertThat(e.dispatch()).isEqualTo(Dispatch.NOT_SENT);
        assertThat(e.info().metadata()).containsEntry("kafka.reach_failure", "dns");
    }
}
