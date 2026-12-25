package io.github.sudoitir.openbroker.kafka.admin;

import io.github.sudoitir.openbroker.BrokerException;
import io.github.sudoitir.openbroker.Dispatch;
import io.github.sudoitir.openbroker.ErrorInfo;
import io.github.sudoitir.openbroker.ErrorReasons;
import io.github.sudoitir.openbroker.NodeId;
import io.github.sudoitir.openbroker.Status;
import java.net.UnknownHostException;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.common.errors.AuthenticationException;
import org.apache.kafka.common.errors.AuthorizationException;
import org.apache.kafka.common.errors.ClusterAuthorizationException;
import org.apache.kafka.common.errors.DisconnectException;
import org.apache.kafka.common.errors.GroupIdNotFoundException;
import org.apache.kafka.common.errors.InvalidConfigurationException;
import org.apache.kafka.common.errors.InvalidPartitionsException;
import org.apache.kafka.common.errors.InvalidReplicationFactorException;
import org.apache.kafka.common.errors.InvalidRequestException;
import org.apache.kafka.common.errors.InvalidTopicException;
import org.apache.kafka.common.errors.NetworkException;
import org.apache.kafka.common.errors.PolicyViolationException;
import org.apache.kafka.common.errors.RetriableException;
import org.apache.kafka.common.errors.SecurityDisabledException;
import org.apache.kafka.common.errors.SslAuthenticationException;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.errors.TopicDeletionDisabledException;
import org.apache.kafka.common.errors.TopicExistsException;
import org.apache.kafka.common.errors.TransactionalIdNotFoundException;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;
import org.apache.kafka.common.errors.UnsupportedVersionException;
import org.jspecify.annotations.Nullable;

/**
 * The driver's failures, as the SDK's status and reasons. The native error goes in metadata under
 * {@value #NATIVE_ERROR} and its class under {@value #NATIVE_CODE}; a client configuration error
 * carries neither, because its text can quote a setting that holds a secret.
 */
public final class KafkaErrors {

    /** Metadata key: the cluster's own error text. */
    public static final String NATIVE_ERROR = "kafka.error";
    /** Metadata key: the Kafka exception's class name. */
    public static final String NATIVE_CODE = "kafka.code";

    /** Metadata key: the Admin call that was refused, such as {@code describeLogDirs}. */
    public static final String API = "kafka.api";
    /** Metadata key: the ACL operation Kafka checks for that call, such as {@code DESCRIBE}. */
    public static final String ACL_OPERATION = "kafka.acl_operation";
    /** Metadata key: the ACL resource type Kafka checks for that call, such as {@code CLUSTER}. */
    public static final String ACL_RESOURCE = "kafka.acl_resource";

    /** A call the driver makes, with the ACL Kafka checks for it. */
    public record Call(String api, String aclOperation, String aclResource) {

        public static final Call DESCRIBE_ACLS = new Call("describeAcls", "DESCRIBE", "CLUSTER");
        public static final Call CREATE_ACLS = new Call("createAcls", "ALTER", "CLUSTER");
        public static final Call DELETE_ACLS = new Call("deleteAcls", "ALTER", "CLUSTER");
        public static final Call DESCRIBE_LOG_DIRS = new Call("describeLogDirs", "DESCRIBE", "CLUSTER");
        public static final Call LIST_PARTITION_REASSIGNMENTS =
                new Call("listPartitionReassignments", "DESCRIBE", "CLUSTER");
        public static final Call ALTER_PARTITION_REASSIGNMENTS =
                new Call("alterPartitionReassignments", "ALTER", "CLUSTER");
        public static final Call ELECT_LEADERS = new Call("electLeaders", "ALTER", "CLUSTER");
        public static final Call DESCRIBE_CONFIGS = new Call("describeConfigs", "DESCRIBE_CONFIGS", "CLUSTER");
        public static final Call DESCRIBE_TOPIC_CONFIGS = new Call("describeConfigs", "DESCRIBE_CONFIGS", "TOPIC");
        public static final Call INCREMENTAL_ALTER_CONFIGS =
                new Call("incrementalAlterConfigs", "ALTER_CONFIGS", "CLUSTER");
        public static final Call DESCRIBE_CLIENT_QUOTAS =
                new Call("describeClientQuotas", "DESCRIBE_CONFIGS", "CLUSTER");
        public static final Call ALTER_CLIENT_QUOTAS = new Call("alterClientQuotas", "ALTER_CONFIGS", "CLUSTER");
        public static final Call DESCRIBE_METADATA_QUORUM = new Call("describeMetadataQuorum", "DESCRIBE", "CLUSTER");

        /** The operation in title case with its words split: {@code DESCRIBE_CONFIGS} reads "Describe configs". */
        String operation() {
            String words = aclOperation.toLowerCase(Locale.ROOT).replace('_', ' ');
            return words.substring(0, 1).toUpperCase(Locale.ROOT) + words.substring(1);
        }

        /** The permission that answers the call, such as "Describe on the cluster resource". */
        public String permission() {
            return operation() + " on the " + aclResource.toLowerCase(Locale.ROOT) + " resource";
        }
    }

    private KafkaErrors() {}

    /** A refusal of a request that was never sent. */
    public static BrokerException refused(Status status, String reason, String message) {
        return new BrokerException(status, ErrorInfo.of(reason), Dispatch.NOT_SENT, null, message);
    }

    /** The failure for what Kafka cannot do: unimplemented, {@code NOT_SUPPORTED}, and not sent. */
    public static BrokerException unimplemented(String what) {
        return refused(Status.UNIMPLEMENTED, ErrorReasons.NOT_SUPPORTED, "Kafka cannot " + what + ".");
    }

    /** The SDK's failure for what a Kafka client threw. */
    public static BrokerException of(Throwable failure, @Nullable NodeId node) {
        return of(failure, node, null);
    }

    /** The SDK's failure for what a Kafka client threw on a call whose ACL is known. */
    public static BrokerException of(Throwable failure, @Nullable NodeId node, @Nullable Call call) {
        if (failure instanceof BrokerException e) {
            return e;
        }
        if (isUnresolvable(failure)) {
            return new BrokerException(
                    Status.UNAVAILABLE,
                    ErrorInfo.of(ErrorReasons.UNREACHABLE, Map.of("kafka.reach_failure", "dns")),
                    Dispatch.NOT_SENT,
                    node,
                    "No bootstrap server resolves.");
        }
        if (failure instanceof ConfigException) {
            return new BrokerException(
                    Status.INVALID_ARGUMENT,
                    ErrorInfo.of(ErrorReasons.INVALID_ARGUMENT),
                    Dispatch.NOT_SENT,
                    node,
                    "The Kafka client rejected the connection settings.");
        }
        Mapped mapped = map(failure);
        Map<String, String> metadata = new LinkedHashMap<>();
        metadata.put(NATIVE_CODE, failure.getClass().getSimpleName());
        if (failure.getMessage() != null) {
            metadata.put(NATIVE_ERROR, failure.getMessage());
        }
        if (call != null && failure instanceof AuthorizationException) {
            metadata.put(API, call.api());
            metadata.put(ACL_OPERATION, call.aclOperation());
            metadata.put(ACL_RESOURCE, call.aclResource());
            return new BrokerException(
                    mapped.status,
                    ErrorInfo.of(mapped.reason, metadata),
                    mapped.dispatch,
                    node,
                    "The account may not " + call.api() + ": Kafka needs the " + call.operation()
                            + " operation on the " + call.aclResource().toLowerCase(Locale.ROOT)
                            + " resource for it",
                    failure);
        }
        return new BrokerException(
                mapped.status,
                ErrorInfo.of(mapped.reason, metadata),
                mapped.dispatch,
                node,
                mapped.message + (failure.getMessage() == null ? "" : ": " + failure.getMessage()),
                failure);
    }

    /** A client that could not be built because none of its bootstrap servers resolves. */
    private static boolean isUnresolvable(Throwable failure) {
        for (Throwable t = failure; t != null; t = t.getCause()) {
            if (t instanceof UnknownHostException
                    || (t instanceof ConfigException
                            && String.valueOf(t.getMessage()).contains("No resolvable bootstrap"))) {
                return true;
            }
        }
        return false;
    }

    private static Mapped map(Throwable failure) {
        return switch (failure) {
            case SslAuthenticationException e ->
                new Mapped(
                        Status.UNAVAILABLE,
                        ErrorReasons.TLS_HANDSHAKE_FAILED,
                        Dispatch.NOT_SENT,
                        "The TLS connection to the cluster could not be established");
            case AuthenticationException e ->
                new Mapped(
                        Status.UNAUTHENTICATED,
                        ErrorReasons.CREDENTIALS_REJECTED,
                        Dispatch.NOT_SENT,
                        "The cluster rejected these credentials");
            case ClusterAuthorizationException e ->
                new Mapped(
                        Status.PERMISSION_DENIED,
                        ErrorReasons.NOT_AUTHORIZED,
                        Dispatch.REJECTED,
                        "The account is not authorized for this cluster-level operation");
            case AuthorizationException e ->
                new Mapped(
                        Status.PERMISSION_DENIED,
                        ErrorReasons.NOT_AUTHORIZED,
                        Dispatch.REJECTED,
                        "The account is not authorized for this");
            case UnsupportedVersionException e ->
                new Mapped(
                        Status.UNIMPLEMENTED,
                        ErrorReasons.UNSUPPORTED_VERSION,
                        Dispatch.NOT_SENT,
                        "The cluster does not support this request");
            case UnknownTopicOrPartitionException e ->
                new Mapped(
                        Status.NOT_FOUND, ErrorReasons.RESOURCE_GONE, Dispatch.REJECTED, "The resource does not exist");
            case GroupIdNotFoundException e ->
                new Mapped(Status.NOT_FOUND, ErrorReasons.RESOURCE_GONE, Dispatch.REJECTED, "The group does not exist");
            case TransactionalIdNotFoundException e ->
                new Mapped(
                        Status.NOT_FOUND,
                        ErrorReasons.RESOURCE_GONE,
                        Dispatch.REJECTED,
                        "The transactional id does not exist");
            case TopicExistsException e ->
                new Mapped(
                        Status.ALREADY_EXISTS,
                        ErrorReasons.RESOURCE_EXISTS,
                        Dispatch.REJECTED,
                        "The topic already exists");
            case InvalidTopicException e ->
                new Mapped(
                        Status.INVALID_ARGUMENT,
                        ErrorReasons.INVALID_ARGUMENT,
                        Dispatch.REJECTED,
                        "The topic name is not valid");
            case InvalidReplicationFactorException e ->
                new Mapped(
                        Status.INVALID_ARGUMENT,
                        ErrorReasons.INVALID_ARGUMENT,
                        Dispatch.REJECTED,
                        "The replication factor is not valid for this cluster");
            case InvalidConfigurationException e ->
                new Mapped(
                        Status.INVALID_ARGUMENT,
                        ErrorReasons.INVALID_ARGUMENT,
                        Dispatch.REJECTED,
                        "The cluster refused a setting");
            case InvalidRequestException e ->
                new Mapped(
                        Status.INVALID_ARGUMENT,
                        ErrorReasons.INVALID_ARGUMENT,
                        Dispatch.REJECTED,
                        "The cluster refused the request; if it changed a setting, that setting may not be dynamic and"
                                + " can then only be changed in server.properties with a restart");
            case InvalidPartitionsException e ->
                new Mapped(
                        Status.INVALID_ARGUMENT,
                        ErrorReasons.INVALID_ARGUMENT,
                        Dispatch.REJECTED,
                        "The partition count is invalid");
            // No authorizer on the brokers: every ACL call is refused with this, which is not an outage.
            case SecurityDisabledException e ->
                new Mapped(
                        Status.FAILED_PRECONDITION,
                        ErrorReasons.NOT_SUPPORTED,
                        Dispatch.REJECTED,
                        "The cluster has no ACL authorizer, so ACLs cannot be read or changed;"
                                + " set authorizer.class.name on the brokers");
            case TopicDeletionDisabledException e ->
                new Mapped(
                        Status.FAILED_PRECONDITION,
                        ErrorReasons.NOT_SUPPORTED,
                        Dispatch.REJECTED,
                        "The cluster does not allow topic deletion; set delete.topic.enable=true on the brokers");
            case PolicyViolationException e ->
                new Mapped(
                        Status.FAILED_PRECONDITION,
                        ErrorReasons.INVALID_ARGUMENT,
                        Dispatch.REJECTED,
                        "A policy on the cluster refused this");
            case TimeoutException _ -> unreachable();
            case DisconnectException _ -> unreachable();
            case NetworkException _ -> unreachable();
            // A leader that moved or is not yet elected, too few replicas in sync: the cluster could not take the
            // write.
            case RetriableException _ -> unreachable();
            default ->
                new Mapped(
                        Status.INTERNAL,
                        ErrorReasons.UNEXPECTED_SYSTEM,
                        Dispatch.REJECTED,
                        "The cluster answered with an error this driver does not map ("
                                + failure.getClass().getSimpleName() + ")");
        };
    }

    private static Mapped unreachable() {
        return new Mapped(Status.UNAVAILABLE, ErrorReasons.UNREACHABLE, Dispatch.IN_DOUBT, "Nothing answered in time");
    }

    private record Mapped(Status status, String reason, Dispatch dispatch, String message) {}
}
