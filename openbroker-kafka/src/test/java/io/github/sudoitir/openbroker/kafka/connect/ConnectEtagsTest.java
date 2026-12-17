package io.github.sudoitir.openbroker.kafka.connect;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import org.junit.jupiter.api.Test;

class ConnectEtagsTest {

    private static final Sensitivity SENSITIVITY = new Sensitivity(Set.of());

    private static String etag(Map<String, String> config, ConnectorState state) {
        return ConnectEtags.of("c", ConnectorType.SINK, "p.Sink", config, SENSITIVITY, state);
    }

    @Test
    void aSecretsValueIsNotPartOfTheEtagButItsNameIs() {
        String first = etag(Map.of("topics", "t", "db.password", "one"), ConnectorState.RUNNING);
        assertThat(etag(Map.of("topics", "t", "db.password", "two"), ConnectorState.RUNNING))
                .isEqualTo(first);
        assertThat(etag(Map.of("topics", "t"), ConnectorState.RUNNING)).isNotEqualTo(first);
        assertThat(etag(Map.of("topics", "t", "other.password", "one"), ConnectorState.RUNNING))
                .isNotEqualTo(first);
    }

    @Test
    void aPlainSettingAndTheStateAreInTheEtag() {
        String first = etag(Map.of("topics", "t"), ConnectorState.RUNNING);
        assertThat(etag(Map.of("topics", "u"), ConnectorState.RUNNING)).isNotEqualTo(first);
        assertThat(etag(Map.of("topics", "t"), ConnectorState.PAUSED)).isNotEqualTo(first);
        assertThat(etag(Map.of("topics", "t"), ConnectorState.RUNNING)).isEqualTo(first);
    }

    @Test
    void aReferenceIsPlainTextToTheEtagBecauseItIsNotTheSecret() {
        assertThat(etag(Map.of("db.password", "${file:/a:b}"), ConnectorState.RUNNING))
                .isNotEqualTo(etag(Map.of("db.password", "${file:/a:c}"), ConnectorState.RUNNING));
    }

    @Test
    void aControlsEtagAlsoFollowsTheTasks() {
        ConnectorTask running = new ConnectorTask(0, ConnectorState.RUNNING, "w", Optional.empty());
        ConnectorTask failed = new ConnectorTask(0, ConnectorState.FAILED, "w", Optional.empty());
        Map<String, String> config = Map.of("topics", "t");
        String one = ConnectEtags.withTasks(
                "c", ConnectorType.SINK, "p", config, SENSITIVITY, ConnectorState.RUNNING, List.of(running));
        String two = ConnectEtags.withTasks(
                "c", ConnectorType.SINK, "p", config, SENSITIVITY, ConnectorState.RUNNING, List.of(failed));
        assertThat(one).isNotEqualTo(two);
    }

    @Test
    void aFreeNameHasItsOwnEtag() {
        assertThat(ConnectEtags.absent("c")).isNotEqualTo(ConnectEtags.absent("d"));
    }
}
