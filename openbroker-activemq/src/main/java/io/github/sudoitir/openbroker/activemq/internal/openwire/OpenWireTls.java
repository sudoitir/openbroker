package io.github.sudoitir.openbroker.activemq.internal.openwire;

import io.github.sudoitir.openbroker.TlsMaterial;
import jakarta.jms.JMSException;
import java.io.IOException;
import java.net.URI;
import java.net.URISyntaxException;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import javax.net.ssl.SSLContext;
import org.apache.activemq.ActiveMQConnectionFactory;
import org.apache.activemq.broker.SslContext;
import org.apache.activemq.transport.Transport;
import org.apache.activemq.transport.TransportFactory;
import org.apache.activemq.util.JMSExceptionSupport;
import org.jspecify.annotations.Nullable;

/**
 * Gives an OpenWire connection the TLS material its caller supplied. The client takes its context from the factory
 * that dials, so each connection has its own and two clusters with different material never see each other's; the
 * driver touches no JVM-wide setting. There is no trust-all path: the client verifies the server's host name unless
 * the material says it must not.
 */
public final class OpenWireTls {

    private OpenWireTls() {}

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

    /** A factory for {@code uri} that dials with {@code material}'s context, or the JVM's defaults without material. */
    static ActiveMQConnectionFactory factory(String uri, Optional<TlsMaterial> material) {
        ActiveMQConnectionFactory factory = material.isEmpty()
                ? new ActiveMQConnectionFactory(uri)
                : new MaterialFactory(uri, material.get().context());
        // Message bodies are never deserialized: no package is trusted, whichever factory dials.
        factory.setTrustedPackages(List.of());
        factory.setTrustAllPackages(false);
        return factory;
    }

    /** A factory whose transports use one fixed context. */
    static final class MaterialFactory extends ActiveMQConnectionFactory {

        private final transient SSLContext context;

        MaterialFactory(String uri, SSLContext context) {
            super(uri);
            this.context = context;
        }

        SSLContext context() {
            return context;
        }

        @Override
        protected Transport createTransport() throws JMSException {
            try {
                return TransportFactory.connect(new URI(getBrokerURL()), new Fixed(context));
            } catch (IOException | URISyntaxException | RuntimeException e) {
                throw JMSExceptionSupport.create("Could not create Transport. Reason: " + e, e);
            }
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
