package io.github.sudoitir.openbroker.kafka.connect;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;

class SensitivityTest {

    private final Sensitivity none = new Sensitivity(Set.of());

    @Test
    void theNameRuleMasksSecretsAndLeavesTheKeyConverterAlone() {
        for (String key : List.of(
                "database.password",
                "connection.PASSWORD",
                "sasl.jaas.config",
                "aws.secret.access.key",
                "api.key",
                "apiKey",
                "aws.access-key.id",
                "ssh.private.key",
                "auth.token",
                "basic.auth.credentials.source")) {
            assertThat(none.isSensitive(key)).as(key).isTrue();
        }
        for (String key : List.of("key.converter", "key.converter.schemas.enable", "topics", "tasks.max", "file")) {
            assertThat(none.isSensitive(key)).as(key).isFalse();
        }
    }

    @Test
    void aSettingThePluginTypesAsAPasswordIsMaskedWhateverItIsCalled() {
        Sensitivity typed = new Sensitivity(Set.of("connection.pin"));
        assertThat(typed.classify("connection.pin", "1234")).isEqualTo(new ConfigValue.Masked());
        assertThat(none.classify("connection.pin", "1234")).isEqualTo(new ConfigValue.Plain("1234"));
    }

    @Test
    void aConfigProviderReferenceIsKeptAsWritten() {
        assertThat(none.classify("database.password", "${file:/etc/secrets/db:password}"))
                .isEqualTo(new ConfigValue.Reference("${file:/etc/secrets/db:password}"));
        // Only a whole placeholder is a reference: the rest of such a value may be the secret.
        assertThat(none.classify("database.password", "pw-${env:SUFFIX}")).isEqualTo(new ConfigValue.Masked());
        assertThat(none.secrets(Map.of("database.password", "${file:/etc/secrets/db:password}")))
                .isEmpty();
    }

    @Test
    void scrubbingRemovesASecretFromATraceAndKeepsOrdinaryWords() {
        String trace = "java.sql.SQLException: login failed for hunter2-long-secret at host";
        assertThat(Sensitivity.scrub(trace, List.of("hunter2-long-secret")))
                .isEqualTo("java.sql.SQLException: login failed for **** at host");
        assertThat(Sensitivity.scrub("no abuse about ab here", List.of("ab"))).isEqualTo("no abuse about **** here");
    }

    @Test
    void theSecretsOfAConfigAreItsSensitiveValues() {
        assertThat(none.secrets(Map.of("a.password", "p1", "topics", "t", "x.token", "")))
                .containsExactly("p1");
    }
}
