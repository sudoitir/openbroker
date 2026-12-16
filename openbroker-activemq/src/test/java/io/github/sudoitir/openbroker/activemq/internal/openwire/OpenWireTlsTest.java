package io.github.sudoitir.openbroker.activemq.internal.openwire;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.sudoitir.openbroker.TlsMaterial;
import java.util.List;
import java.util.Optional;
import javax.net.ssl.SSLContext;
import org.apache.activemq.ActiveMQConnectionFactory;
import org.junit.jupiter.api.Test;

class OpenWireTlsTest {

    private static TlsMaterial material(boolean verify) throws Exception {
        return new TlsMaterial("m", SSLContext.getDefault(), verify, List.of(), List.of());
    }

    @Test
    void hostNameVerificationStaysOnUnlessTheMaterialTurnsItOff() throws Exception {
        assertThat(OpenWireTls.uriOptions(true, Optional.of(material(true)))).isEmpty();
        assertThat(OpenWireTls.uriOptions(true, Optional.empty())).isEmpty();
        assertThat(OpenWireTls.uriOptions(true, Optional.of(material(false))))
                .containsExactly("socket.verifyHostName=false");
    }

    @Test
    void aPlainAddressTakesNoTlsOptions() throws Exception {
        assertThat(OpenWireTls.uriOptions(false, Optional.of(material(false)))).isEmpty();
    }

    @Test
    void protocolsAndSuitesAreHandedToTheSocket() throws Exception {
        TlsMaterial m = new TlsMaterial("m", SSLContext.getDefault(), true, List.of("TLSv1.3"), List.of("A", "B"));
        assertThat(OpenWireTls.uriOptions(true, Optional.of(m)))
                .containsExactly("socket.enabledProtocols=TLSv1.3", "socket.enabledCipherSuites=A,B");
    }

    @Test
    void aSecureAddressDialsWithTheCallersContextAndAPlainOneNeedsNone() throws Exception {
        SSLContext context = SSLContext.getDefault();

        ActiveMQConnectionFactory secure = OpenWireTls.factory("ssl://localhost:61617", Optional.of(material(true)));

        assertThat(secure)
                .isInstanceOfSatisfying(
                        OpenWireTls.MaterialFactory.class,
                        f -> assertThat(f.context()).isSameAs(context));
        assertThat(OpenWireTls.factory("ssl://localhost:61617", Optional.empty()))
                .isNotInstanceOf(OpenWireTls.MaterialFactory.class);
    }

    @Test
    void noPackageIsTrustedOnEitherPath() throws Exception {
        for (Optional<TlsMaterial> material : List.of(Optional.<TlsMaterial>empty(), Optional.of(material(true)))) {
            ActiveMQConnectionFactory factory = OpenWireTls.factory("ssl://localhost:61617", material);

            assertThat(factory.getTrustedPackages()).isEmpty();
            assertThat(factory.isTrustAllPackages()).isFalse();
        }
    }
}
