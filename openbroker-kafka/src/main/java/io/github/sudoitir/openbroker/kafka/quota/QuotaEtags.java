package io.github.sudoitir.openbroker.kafka.quota;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.Map;
import java.util.TreeMap;

/**
 * An etag over every quota on a cluster. An effective limit depends on every row (a default, a user, a pair), so a
 * change is only the one that was previewed while no row has moved. Hex of the first 16 digest bytes.
 */
final class QuotaEtags {

    private QuotaEtags() {}

    static String of(Map<QuotaEntity, Map<String, Double>> rows) {
        Map<String, Map<String, Double>> sorted = new TreeMap<>();
        rows.forEach((entity, limits) -> sorted.put(entity.label(), new TreeMap<>(limits)));
        StringBuilder text = new StringBuilder();
        sorted.forEach((label, limits) -> {
            text.append(label).append('\u0000');
            limits.forEach(
                    (key, value) -> text.append(key).append('=').append(value).append(';'));
            text.append('\u0000');
        });
        try {
            byte[] digest =
                    MessageDigest.getInstance("SHA-256").digest(text.toString().getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(digest, 0, 16);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("Every Java runtime has SHA-256", e);
        }
    }
}
