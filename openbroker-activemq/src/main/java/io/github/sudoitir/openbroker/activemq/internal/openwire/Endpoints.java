package io.github.sudoitir.openbroker.activemq.internal.openwire;

import io.github.sudoitir.openbroker.BrokerException;
import io.github.sudoitir.openbroker.activemq.internal.Refusals;
import java.net.URI;
import java.net.URISyntaxException;

/**
 * The OpenWire addresses the driver dials. The ActiveMQ client reads a whole language into its connection URI
 * ({@code failover:}, {@code vm:}, {@code discovery:}, {@code masterslave:}, composite URIs, and options that change
 * what a transport does), so the driver accepts exactly {@code tcp://host:port} or {@code ssl://host:port} and builds
 * the URI the client sees itself.
 */
public final class Endpoints {

    private Endpoints() {}

    /**
     * One parsed OpenWire address.
     *
     * @param tls whether the address is {@code ssl://}
     * @param host the host, as written
     * @param port the port
     */
    public record Endpoint(boolean tls, String host, int port) {

        /** The address as the caller wrote it, which is also how the interceptor sees the endpoint. */
        public String address() {
            return (tls ? "ssl://" : "tcp://") + authority();
        }

        private String authority() {
            return (host.indexOf(':') >= 0 ? "[" + host + "]" : host) + ":" + port;
        }
    }

    /**
     * The address {@code address} names.
     *
     * @throws BrokerException {@code INVALID_ARGUMENT}, request not sent, for any other form
     */
    public static Endpoint parse(String address) {
        URI uri;
        try {
            uri = new URI(address);
        } catch (URISyntaxException e) {
            throw invalid();
        }
        boolean tls = "ssl".equals(uri.getScheme());
        if (!tls && !"tcp".equals(uri.getScheme())) {
            throw invalid();
        }
        String host = uri.getHost();
        boolean bare = uri.getRawUserInfo() == null
                && uri.getRawQuery() == null
                && uri.getRawFragment() == null
                && (uri.getRawPath() == null || uri.getRawPath().isEmpty());
        if (host == null || host.isBlank() || uri.getPort() < 1 || uri.getPort() > 65535 || !bare) {
            throw invalid();
        }
        String bareHost = host.startsWith("[") ? host.substring(1, host.length() - 1) : host;
        return new Endpoint(tls, bareHost, uri.getPort());
    }

    // The address is never echoed: a user-info part could hold a secret.
    private static BrokerException invalid() {
        return Refusals.invalid(
                "An OpenWire address is tcp://host:port or ssl://host:port, with no user, path, query"
                        + " or other form: the client's failover:, vm:, discovery: and masterslave: addresses are not accepted.");
    }
}
