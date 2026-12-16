package io.github.sudoitir.openbroker.activemq.internal.openwire;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.sudoitir.openbroker.TlsMaterial;
import java.util.List;
import java.util.Optional;
import javax.net.ssl.SSLContext;
import org.apache.activemq.broker.SslContext;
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
    void theClientSeesTheCallersContextDuringTheDialAndTheOldOneAfter() throws Exception {
        SSLContext context = SSLContext.getDefault();
        SslContext before = SslContext.getCurrentSslContext();
        SSLContext seen = OpenWireTls.dialing(
                Optional.of(material(true)),
                () -> SslContext.getCurrentSslContext().getSSLContext());
        assertThat(seen).isSameAs(context);
        assertThat(SslContext.getCurrentSslContext()).isSameAs(before);
    }

    @Test
    void theOldContextIsRestoredWhenTheDialFails() throws Exception {
        SslContext before = SslContext.getCurrentSslContext();
        assertThatThrownBy(() -> OpenWireTls.dialing(Optional.of(material(true)), () -> {
                    throw new IllegalStateException("down");
                }))
                .isInstanceOf(IllegalStateException.class);
        assertThat(SslContext.getCurrentSslContext()).isSameAs(before);
    }
}
