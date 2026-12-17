package io.github.sudoitir.openbroker.kafka.connect;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.TreeSet;

/**
 * Etags over a connector. The secret values are left out: the names of the secret settings count, the values do not,
 * so a weak password has no guessable digest and a secret changed elsewhere does not invalidate a preview. Hex of the
 * first 16 digest bytes.
 */
final class ConnectEtags {

    private ConnectEtags() {}

    /** The etag of a connector that does not exist, so a create previewed on a free name is refused once it is taken. */
    static String absent(String name) {
        return digest("absent" + '\u0000' + name);
    }

    static String of(
            String name,
            ConnectorType type,
            String plugin,
            Map<String, String> config,
            Sensitivity sensitivity,
            ConnectorState state) {
        return digest(text(name, type, plugin, config, sensitivity, state));
    }

    /** The etag of a connector a control acts on: its tasks and their states count as well. */
    static String withTasks(
            String name,
            ConnectorType type,
            String plugin,
            Map<String, String> config,
            Sensitivity sensitivity,
            ConnectorState state,
            List<ConnectorTask> tasks) {
        StringBuilder text = new StringBuilder(text(name, type, plugin, config, sensitivity, state));
        tasks.stream()
                .sorted(Comparator.comparingInt(ConnectorTask::id))
                .forEach(task ->
                        text.append(task.id()).append('=').append(task.state()).append(';'));
        return digest(text.toString());
    }

    private static String text(
            String name,
            ConnectorType type,
            String plugin,
            Map<String, String> config,
            Sensitivity sensitivity,
            ConnectorState state) {
        StringBuilder text = new StringBuilder();
        text.append(name)
                .append('\u0000')
                .append(type)
                .append('\u0000')
                .append(plugin)
                .append('\u0000');
        TreeMap<String, String> plain = new TreeMap<>();
        TreeSet<String> secret = new TreeSet<>();
        config.forEach((key, value) -> {
            if (sensitivity.isSensitive(key) && !Sensitivity.isReference(value)) {
                secret.add(key);
            } else {
                plain.put(key, value);
            }
        });
        plain.forEach((key, value) -> text.append(key).append('=').append(value).append(';'));
        text.append('\u0000');
        secret.forEach(key -> text.append(key).append(';'));
        text.append('\u0000').append(state);
        return text.toString();
    }

    private static String digest(String text) {
        try {
            byte[] digest = MessageDigest.getInstance("SHA-256").digest(text.getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(digest, 0, 16);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("Every Java runtime has SHA-256", e);
        }
    }
}
