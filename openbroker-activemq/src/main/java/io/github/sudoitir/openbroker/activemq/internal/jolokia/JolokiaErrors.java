package io.github.sudoitir.openbroker.activemq.internal.jolokia;

import io.github.sudoitir.openbroker.BrokerException;
import io.github.sudoitir.openbroker.Dispatch;
import io.github.sudoitir.openbroker.ErrorInfo;
import io.github.sudoitir.openbroker.ErrorReasons;
import io.github.sudoitir.openbroker.NodeId;
import io.github.sudoitir.openbroker.Plane;
import io.github.sudoitir.openbroker.Status;
import io.github.sudoitir.openbroker.access.Remedy;
import io.github.sudoitir.openbroker.activemq.ActiveMqRemedies;
import io.github.sudoitir.openbroker.activemq.JolokiaResponse;
import java.net.URI;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import org.jspecify.annotations.Nullable;

/** Failures of the management plane, each carrying the remedy that fixes it as metadata. */
public final class JolokiaErrors {

    public static final String NATIVE_ERROR = "activemq.error";
    public static final String NATIVE_TYPE = "activemq.error_type";
    /** Metadata key naming the remedy; the values are the constants below. */
    public static final String REMEDY = "activemq.remedy";
    /** Metadata key holding the origin the client sent, for {@link #ORIGIN_NOT_ALLOWED}. */
    public static final String ORIGIN = "activemq.origin";

    public static final String WEB_CREDENTIALS = "web_credentials";
    public static final String ADMIN_ROLE = "jolokia_admin_role";
    public static final String ORIGIN_NOT_ALLOWED = "jolokia_origin";
    public static final String REMOTE_ACCESS = "jetty_remote_access";
    public static final String OPERATIONS = "jolokia_operations";

    public static final String CREDENTIALS_MESSAGE = "The broker's console rejected these credentials.";
    public static final String WRONG_PATH_MESSAGE =
            "No Jolokia agent here. The ActiveMQ console serves it at /api/jolokia.";
    public static final String NOT_CLASSIC_MESSAGE =
            "This is a Jolokia agent, but no ActiveMQ Classic broker is registered on it.";
    public static final String TLS_MESSAGE = "The TLS connection to the broker could not be established.";
    public static final String BAD_RESPONSE_MESSAGE = "The broker answered, but not with a Jolokia response.";

    public static final String MBEAN_ABSENT = "InstanceNotFoundException";
    static final String INVALID_SELECTOR = "InvalidSelectorException";
    static final String NOT_DEAD_LETTER = "only possible on Dead Letter Queues";

    private JolokiaErrors() {}

    /** The remedy a failure names, when it names one. */
    public static Optional<Remedy> remedy(BrokerException e) {
        String id = e.info().metadata().get(REMEDY);
        if (id == null) {
            return Optional.empty();
        }
        return switch (id) {
            case WEB_CREDENTIALS -> Optional.of(ActiveMqRemedies.WEB_CREDENTIALS);
            case ADMIN_ROLE -> Optional.of(ActiveMqRemedies.JOLOKIA_ADMIN_ROLE);
            case REMOTE_ACCESS -> Optional.of(ActiveMqRemedies.JETTY_REMOTE_ACCESS);
            case OPERATIONS -> Optional.of(ActiveMqRemedies.JOLOKIA_OPERATIONS);
            case ORIGIN_NOT_ALLOWED ->
                Optional.of(ActiveMqRemedies.jolokiaOrigin(e.info().metadata().getOrDefault(ORIGIN, "<origin>")));
            default -> Optional.empty();
        };
    }

    static BrokerException of(
            Status status,
            String reason,
            Dispatch dispatch,
            @Nullable NodeId node,
            String message,
            Map<String, String> metadata,
            @Nullable Throwable cause) {
        return new BrokerException(status, ErrorInfo.of(reason, metadata), dispatch, node, message, cause);
    }

    public static BrokerException unreachable(
            @Nullable NodeId node, String message, Dispatch dispatch, boolean remedy, Throwable cause) {
        return of(
                Status.UNAVAILABLE,
                ErrorReasons.UNREACHABLE,
                dispatch,
                node,
                message,
                remedy ? Map.of(REMEDY, REMOTE_ACCESS) : Map.of(),
                cause);
    }

    /** A 401 or a 403 of the console, with the remedy for each. */
    public static BrokerException credentialsRejected(@Nullable NodeId node, int httpStatus, String message) {
        return of(
                httpStatus == 403 ? Status.PERMISSION_DENIED : Status.UNAUTHENTICATED,
                ErrorReasons.CREDENTIALS_REJECTED,
                Dispatch.REJECTED,
                node,
                message,
                Map.of(
                        ErrorReasons.PLANE,
                        Plane.MANAGEMENT.name(),
                        REMEDY,
                        httpStatus == 403 ? ADMIN_ROLE : WEB_CREDENTIALS),
                null);
    }

    /** Jolokia's CORS check refused the request, which it reports in the body of a 200. */
    public static BrokerException originRefused(@Nullable NodeId node, String origin, String error) {
        return of(
                Status.PERMISSION_DENIED,
                ErrorReasons.CREDENTIALS_REJECTED,
                Dispatch.REJECTED,
                node,
                "The Jolokia agent refused the request's origin " + origin + ": " + error,
                Map.of(ErrorReasons.PLANE, Plane.MANAGEMENT.name(), REMEDY, ORIGIN_NOT_ALLOWED, ORIGIN, origin),
                null);
    }

    public static BrokerException notClassic(@Nullable NodeId node) {
        return of(
                Status.FAILED_PRECONDITION,
                ErrorReasons.UNEXPECTED_SYSTEM,
                Dispatch.REJECTED,
                node,
                NOT_CLASSIC_MESSAGE,
                Map.of(),
                null);
    }

    public static BrokerException wrongPath(@Nullable NodeId node, String message) {
        return of(Status.NOT_FOUND, ErrorReasons.ENDPOINT_NOT_FOUND, Dispatch.REJECTED, node, message, Map.of(), null);
    }

    public static BrokerException tls(@Nullable NodeId node, String message, @Nullable Throwable cause) {
        return of(
                Status.UNAVAILABLE,
                ErrorReasons.TLS_HANDSHAKE_FAILED,
                Dispatch.NOT_SENT,
                node,
                message,
                Map.of(),
                cause);
    }

    public static BrokerException badResponse(@Nullable NodeId node, String message, @Nullable Throwable cause) {
        return of(Status.INTERNAL, ErrorReasons.BAD_RESPONSE, Dispatch.IN_DOUBT, node, message, Map.of(), cause);
    }

    public static BrokerException responseTooLarge(@Nullable NodeId node, long limit) {
        return of(
                Status.RESOURCE_EXHAUSTED,
                ErrorReasons.RESPONSE_TOO_LARGE,
                Dispatch.IN_DOUBT,
                node,
                "The broker's answer was larger than the " + limit + "-byte limit.",
                Map.of(),
                null);
    }

    /** The broker's own refusal of one request, as the failure it means. */
    public static BrokerException refusal(@Nullable NodeId node, JolokiaResponse response, String operation) {
        String error = response.error() == null ? "status " + response.status() : response.error();
        String type = response.errorType() == null ? "" : response.errorType();
        Map<String, String> native_ = new HashMap<>();
        native_.put(NATIVE_ERROR, error);
        if (!type.isEmpty()) {
            native_.put(NATIVE_TYPE, type);
        }
        if (response.status() == 404 || type.contains(MBEAN_ABSENT)) {
            return of(
                    Status.NOT_FOUND,
                    ErrorReasons.RESOURCE_GONE,
                    Dispatch.REJECTED,
                    node,
                    operation + ": the destination is no longer on this node: " + error,
                    native_,
                    null);
        }
        if (type.contains(INVALID_SELECTOR)) {
            return of(
                    Status.INVALID_ARGUMENT,
                    ErrorReasons.INVALID_FILTER,
                    Dispatch.REJECTED,
                    node,
                    "The broker refused the selector: " + error,
                    native_,
                    null);
        }
        if (error.contains(NOT_DEAD_LETTER)) {
            return of(
                    Status.FAILED_PRECONDITION,
                    ErrorReasons.PRECONDITION_FAILED,
                    Dispatch.REJECTED,
                    node,
                    "Retry is only possible on a dead-letter queue.",
                    native_,
                    null);
        }
        if (response.status() == 403) {
            native_.put(REMEDY, OPERATIONS);
            return of(
                    Status.PERMISSION_DENIED,
                    ErrorReasons.NOT_AUTHORIZED,
                    Dispatch.REJECTED,
                    node,
                    operation + " is not allowed by the Jolokia policy: " + error,
                    native_,
                    null);
        }
        return of(
                Status.INTERNAL,
                ErrorReasons.BAD_RESPONSE,
                Dispatch.REJECTED,
                node,
                operation + " failed: " + error,
                native_,
                null);
    }

    /** Host and port of an endpoint, with no credentials or path. */
    static String hostPort(URI uri) {
        if (uri.getHost() == null) {
            return "unknown";
        }
        return uri.getPort() < 0 ? uri.getHost() : uri.getHost() + ":" + uri.getPort();
    }
}
