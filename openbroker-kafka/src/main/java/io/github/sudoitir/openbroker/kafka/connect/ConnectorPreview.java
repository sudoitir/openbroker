package io.github.sudoitir.openbroker.kafka.connect;

import io.github.sudoitir.openbroker.operation.Preview;
import java.util.List;
import java.util.Objects;

/**
 * What a connector change would do. Connect has no dry run for a write, so a settings change is judged by its
 * validation endpoint and the connector as it is now.
 *
 * @param preview the settings that change (secrets masked), the tasks affected, and the etag
 * @param changes every setting the change touches
 * @param errors what validation refused; empty when the settings are accepted
 * @param valid whether Connect would accept the change
 * @param tasks the tasks the change reaches, in their current state
 * @param topics the topics the connector reads or writes
 * @param effects what the change does, as short sentences
 */
public record ConnectorPreview(
        Preview preview,
        List<ConfigChange> changes,
        List<ConfigError> errors,
        boolean valid,
        List<ConnectorTask> tasks,
        List<String> topics,
        List<String> effects) {

    public ConnectorPreview {
        Objects.requireNonNull(preview, "preview");
        changes = List.copyOf(changes);
        errors = List.copyOf(errors);
        tasks = List.copyOf(tasks);
        topics = List.copyOf(topics);
        effects = List.copyOf(effects);
    }
}
