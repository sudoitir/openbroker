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
                "database.secret",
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
        assertThat(none.classify("database.secret", "${file:/etc/secrets/db:value}"))
                .isEqualTo(new ConfigValue.Reference("${file:/etc/secrets/db:value}"));
        // Only a whole placeholder is a reference: the rest of such a value may be the secret.
        assertThat(none.classify("database.secret", "pw-${env:SUFFIX}")).isEqualTo(new ConfigValue.Masked());
        assertThat(none.secrets(Map.of("database.secret", "${file:/etc/secrets/db:value}")))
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
        assertThat(none.secrets(Map.of("a.secret", "p1", "topics", "t", "x.token", "")))
                .containsExactly("p1");
    }

    @Test
    void theConservativeRuleMasksWhatCouldBeASecretWhenTheTypesAreUnknown() {
        Sensitivity guess = Sensitivity.conservative();
        for (String key : List.of(
                "ssl.keystore.key",
                "ssl.truststore.certificates",
                "client.cert",
                "sasl.mechanism",
                "x.pin",
                "auth.header",
                "signing.salt",
                "db.token")) {
            assertThat(guess.isSensitive(key)).as(key).isTrue();
        }
        for (String key : List.of(
                "key.converter", "key.converter.schemas.enable", "value.converter", "topics", "tasks.max", "file")) {
            assertThat(guess.isSensitive(key)).as(key).isFalse();
        }
        assertThat(guess.and(Set.of("other")).isSensitive("ssl.keystore.key")).isTrue();
    }

    @Test
    void theClassNamesAConnectorCanBeGivenAsAreFoundTheWayConnectFindsThem() {
        List<String> classes = List.of("x.a.AliasSinkConnector", "x.b.OtherSourceConnector");
        assertThat(PluginNames.match("x.a.AliasSinkConnector", classes)).contains("x.a.AliasSinkConnector");
        assertThat(PluginNames.match("AliasSinkConnector", classes)).contains("x.a.AliasSinkConnector");
        assertThat(PluginNames.match("AliasSink", classes)).contains("x.a.AliasSinkConnector");
        assertThat(PluginNames.match("Alias", classes)).isEmpty();
        assertThat(PluginNames.match("", classes)).isEmpty();
    }

    @Test
    void anAliasTwoClassesShareMatchesNeither() {
        List<String> classes = List.of("x.a.DupSinkConnector", "x.b.DupSinkConnector", "x.c.Other");
        assertThat(PluginNames.match("DupSink", classes)).isEmpty();
        assertThat(PluginNames.match("DupSinkConnector", classes)).isEmpty();
        assertThat(PluginNames.match("x.a.DupSinkConnector", classes)).contains("x.a.DupSinkConnector");
    }
}
