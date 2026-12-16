package io.github.sudoitir.openbroker.activemq.internal.openwire;

import io.github.sudoitir.openbroker.BrokerException;
import io.github.sudoitir.openbroker.Dispatch;
import io.github.sudoitir.openbroker.ErrorInfo;
import io.github.sudoitir.openbroker.ErrorReasons;
import io.github.sudoitir.openbroker.NodeId;
import io.github.sudoitir.openbroker.Plane;
import io.github.sudoitir.openbroker.Status;
import io.github.sudoitir.openbroker.model.ResourceId;
import jakarta.jms.IllegalStateException;
import jakarta.jms.InvalidDestinationException;
import jakarta.jms.InvalidSelectorException;
import jakarta.jms.JMSSecurityException;
import jakarta.jms.ResourceAllocationException;
import jakarta.jms.TransactionRolledBackException;
import java.io.IOException;
import java.net.ConnectException;
import java.net.UnknownHostException;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import javax.net.ssl.SSLException;
import org.apache.activemq.ConnectionFailedException;
import org.jspecify.annotations.Nullable;

/** The failures of a link, in the SDK's terms: the status and dispatch the contract fixes for each. */
public final class LinkErrors {

    private LinkErrors() {}

    /** The link is down and nothing was sent: a sender keeps the message for the recovery. */
    public static BrokerException down(NodeId node, String message, @Nullable Throwable cause) {
        return new BrokerException(
                Status.UNAVAILABLE, ErrorInfo.of(ErrorReasons.UNREACHABLE), Dispatch.NOT_SENT, node, message, cause);
    }

    /** The link was lost while a call was in flight: the broker may or may not have acted. */
    public static BrokerException inDoubt(NodeId node, String message, @Nullable Throwable cause) {
        return new BrokerException(
                Status.UNAVAILABLE, ErrorInfo.of(ErrorReasons.UNREACHABLE), Dispatch.IN_DOUBT, node, message, cause);
    }

    public static BrokerException closed(NodeId node, String what) {
        return new BrokerException(
                Status.FAILED_PRECONDITION,
                ErrorInfo.of(ErrorReasons.PRECONDITION_FAILED),
                Dispatch.NOT_SENT,
                node,
                "The " + what + " is closed.");
    }

    /** A message handed out before the link recovered; the broker delivers it again. */
    public static BrokerException stale(NodeId node) {
        return new BrokerException(
                Status.FAILED_PRECONDITION,
                ErrorInfo.of(ErrorReasons.DELIVERY_STALE),
                Dispatch.NOT_SENT,
                node,
                "The link recovered after this message was delivered; the broker delivers it again.");
    }

    /** A transaction the loss of its link ended. */
    public static BrokerException rolledBack(NodeId node) {
        return new BrokerException(
                Status.ABORTED,
                ErrorInfo.of(ErrorReasons.TRANSACTION_ROLLED_BACK),
                Dispatch.REJECTED,
                node,
                "The link was lost and the transaction was rolled back; do it again.");
    }

    /** Whether the client failed because the connection did, not because the broker refused the call. */
    public static boolean linkLevel(Throwable e) {
        if (e instanceof IllegalStateException || e instanceof ConnectionFailedException || e instanceof IOException) {
            return true;
        }
        return e instanceof jakarta.jms.JMSException j
                && !(j instanceof JMSSecurityException)
                && (cause(j, IOException.class) || closedText(j.getMessage()));
    }

    private static boolean closedText(@Nullable String message) {
        if (message == null) {
            return false;
        }
        String text = message.toLowerCase(Locale.ROOT);
        return text.contains("is closed") || text.contains("transport disposed") || text.contains("connection reset");
    }

    /**
     * A client failure in the SDK's terms. A refusal names the plane it came from and, when known, the resource it
     * was about. A message that could hold a secret (a connection URL, a selector) is never copied into the text.
     */
    public static BrokerException failure(NodeId node, Throwable e, Optional<ResourceId> resource) {
        if (e instanceof JMSSecurityException s) {
            return security(node, s, resource);
        }
        if (e instanceof InvalidSelectorException) {
            return new BrokerException(
                    Status.INVALID_ARGUMENT,
                    ErrorInfo.of(ErrorReasons.INVALID_FILTER),
                    Dispatch.NOT_SENT,
                    node,
                    "The broker did not accept the message filter.");
        }
        if (e instanceof InvalidDestinationException) {
            return new BrokerException(
                    Status.NOT_FOUND,
                    ErrorInfo.of(ErrorReasons.RESOURCE_GONE),
                    Dispatch.REJECTED,
                    node,
                    "The destination is not on this node: " + e.getMessage());
        }
        if (e instanceof ResourceAllocationException) {
            return new BrokerException(
                    Status.RESOURCE_EXHAUSTED,
                    ErrorInfo.of(ErrorReasons.DESTINATION_FULL),
                    Dispatch.REJECTED,
                    node,
                    "The broker's memory or store limit stops this destination taking messages: " + e.getMessage());
        }
        if (e instanceof TransactionRolledBackException) {
            return rolledBack(node);
        }
        if (cause(e, SSLException.class)) {
            return new BrokerException(
                    Status.UNAVAILABLE,
                    ErrorInfo.of(ErrorReasons.TLS_HANDSHAKE_FAILED),
                    Dispatch.NOT_SENT,
                    node,
                    "The TLS handshake with the broker failed; check that its certificate is trusted and matches"
                            + " the host name.",
                    e);
        }
        if (cause(e, ConnectException.class) || cause(e, UnknownHostException.class)) {
            return down(node, "Could not reach the broker over OpenWire.", e);
        }
        if (linkLevel(e)) {
            return down(node, "The OpenWire link was lost: " + e.getMessage(), e);
        }
        return new BrokerException(
                Status.UNAVAILABLE,
                ErrorInfo.of(ErrorReasons.UNEXPECTED_SYSTEM),
                Dispatch.IN_DOUBT,
                node,
                "The OpenWire call failed: " + e.getMessage(),
                e);
    }

    private static BrokerException security(NodeId node, JMSSecurityException e, Optional<ResourceId> resource) {
        String text = String.valueOf(e.getMessage()).toLowerCase(Locale.ROOT);
        if (!text.contains("not authorized")) {
            return new BrokerException(
                    Status.UNAUTHENTICATED,
                    ErrorInfo.of(ErrorReasons.CREDENTIALS_REJECTED, Map.of(ErrorReasons.PLANE, Plane.DATA.name())),
                    Dispatch.REJECTED,
                    node,
                    "The broker rejected the account's credentials.");
        }
        Map<String, String> metadata = new LinkedHashMap<>();
        metadata.put(ErrorReasons.PLANE, Plane.DATA.name());
        resource.ifPresent(id -> metadata.put(ErrorReasons.RESOURCE, id.format()));
        return new BrokerException(
                Status.PERMISSION_DENIED,
                ErrorInfo.of(ErrorReasons.NOT_AUTHORIZED, metadata),
                Dispatch.REJECTED,
                node,
                "The broker refused this for the account: " + e.getMessage());
    }

    private static boolean cause(Throwable t, Class<? extends Throwable> type) {
        for (Throwable c = t; c != null; c = c.getCause() == c ? null : c.getCause()) {
            if (type.isInstance(c)) {
                return true;
            }
        }
        return false;
    }
}
