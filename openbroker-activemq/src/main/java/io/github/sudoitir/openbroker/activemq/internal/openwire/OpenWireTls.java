package io.github.sudoitir.openbroker.activemq.internal.openwire;

import io.github.sudoitir.openbroker.TlsMaterial;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.locks.ReentrantLock;
import javax.net.ssl.SSLContext;
import org.apache.activemq.broker.SslContext;
import org.jspecify.annotations.Nullable;

/**
 * Gives an OpenWire connection the TLS material its caller supplied. The ActiveMQ client finds its context in one
 * JVM-wide slot, read while a transport is created, so a dial sets the slot, creates its connection and restores the
 * slot under one lock: two clusters with different material never see each other's. There is no trust-all path: the
 * client verifies the server's host name unless the material says it must not.
 */
public final class OpenWireTls {

    private static final ReentrantLock DIAL = new ReentrantLock();

    private OpenWireTls() {}

    /** One dial, run with the slot holding the caller's context. */
    @FunctionalInterface
    public interface Dial<T, E extends Exception> {
        T run() throws E;
    }

    /** The URI options the material asks for on an {@code ssl://} address; empty for {@code tcp://}. */
    static List<String> uriOptions(boolean tls, Optional<TlsMaterial> material) {
        List<String> options = new ArrayList<>();
        if (!tls) {
            return options;
        }
        if (material.isPresent() && !material.get().hostnameVerification()) {
            options.add("socket.verifyHostName=false");
        }
        material.ifPresent(m -> {
            if (!m.protocols().isEmpty()) {
                options.add("socket.enabledProtocols=" + String.join(",", m.protocols()));
            }
            if (!m.cipherSuites().isEmpty()) {
                options.add("socket.enabledCipherSuites=" + String.join(",", m.cipherSuites()));
            }
        });
        return options;
    }

    /** Runs {@code dial} with {@code material}'s context in the client's slot; without material, the JVM's defaults. */
    public static <T, E extends Exception> T dialing(Optional<TlsMaterial> material, Dial<T, E> dial) throws E {
        if (material.isEmpty()) {
            return dial.run();
        }
        DIAL.lock();
        SslContext previous = SslContext.getCurrentSslContext();
        try {
            SslContext.setCurrentSslContext(new Fixed(material.get().context()));
            return dial.run();
        } finally {
            SslContext.setCurrentSslContext(previous);
            DIAL.unlock();
        }
    }

    private static final class Fixed extends SslContext {

        private final SSLContext context;

        Fixed(SSLContext context) {
            this.context = context;
        }

        @Override
        public @Nullable SSLContext getSSLContext() {
            return context;
        }
    }
}
