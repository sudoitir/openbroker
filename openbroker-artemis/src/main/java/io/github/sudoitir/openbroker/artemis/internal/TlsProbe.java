package io.github.sudoitir.openbroker.artemis.internal;

import io.github.sudoitir.openbroker.TlsMaterial;
import java.io.EOFException;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.net.URI;
import java.time.Duration;
import java.util.Optional;
import javax.net.ssl.SSLException;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLSocket;

/**
 * Finds out whether TLS is why a Core connection could not be opened. The Artemis client reports a failed handshake only
 * as not connected and drops the cause, so after such a failure the handshake is made once more on a bare socket, with
 * the same material. It sends nothing but the handshake, and a connection that opens never pays for it.
 */
final class TlsProbe {

    /** How long to wait for the broker to refuse a client certificate, which TLS 1.3 says only after the handshake. */
    private static final Duration AFTER_HANDSHAKE = Duration.ofSeconds(1);

    private TlsProbe() {}

    /**
     * Why the handshake with {@code endpoint} fails; empty when it does not, or when the address does not answer, closes
     * the connection without a word, or cannot be read as one host and port.
     */
    static Optional<SSLException> failure(String endpoint, TlsMaterial material, Duration timeout) {
        URI address;
        try {
            address = URI.create(CoreLinks.dialable(endpoint));
        } catch (IllegalArgumentException _) {
            return Optional.empty();
        }
        if (address.getHost() == null || address.getPort() < 0) {
            return Optional.empty();
        }
        int millis = Math.toIntExact(Math.clamp(timeout.toMillis(), 1, Integer.MAX_VALUE));
        try (Socket plain = new Socket()) {
            plain.connect(new InetSocketAddress(address.getHost(), address.getPort()), millis);
            plain.setSoTimeout(millis);
            handshake(plain, address, material);
            return Optional.empty();
        } catch (SSLException e) {
            // A connection that just ends may be a proxy whose broker is down: that says nothing about TLS.
            return e.getCause() instanceof EOFException ? Optional.empty() : Optional.of(e);
        } catch (IOException _) {
            return Optional.empty();
        }
    }

    private static void handshake(Socket plain, URI address, TlsMaterial material) throws IOException {
        try (SSLSocket socket = (SSLSocket)
                material.context().getSocketFactory().createSocket(plain, address.getHost(), address.getPort(), true)) {
            SSLParameters parameters = socket.getSSLParameters();
            if (material.hostnameVerification()) {
                parameters.setEndpointIdentificationAlgorithm("HTTPS");
            }
            if (!material.protocols().isEmpty()) {
                parameters.setProtocols(material.protocols().toArray(String[]::new));
            }
            if (!material.cipherSuites().isEmpty()) {
                parameters.setCipherSuites(material.cipherSuites().toArray(String[]::new));
            }
            socket.setSSLParameters(parameters);
            socket.startHandshake();
            socket.setSoTimeout(Math.min(plain.getSoTimeout(), Math.toIntExact(AFTER_HANDSHAKE.toMillis())));
            try {
                socket.getInputStream().read();
            } catch (SocketTimeoutException _) {
                // The broker waits for the client to speak: it accepted the handshake.
            }
        }
    }
}
