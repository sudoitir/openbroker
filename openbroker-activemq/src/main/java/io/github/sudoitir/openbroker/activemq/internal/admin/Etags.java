package io.github.sudoitir.openbroker.activemq.internal.admin;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Base64;

/**
 * Etags of previews. ActiveMQ Classic exposes no identity for a destination that survives a delete and a create,
 * so an etag holds what can be read (whether the resource exists and, where an operation destroys messages, how
 * many it holds) and states {@code EtagBasis.CONFIGURATION} (ADR-0034).
 */
final class Etags {

    private Etags() {}

    static String of(Object... parts) {
        StringBuilder text = new StringBuilder();
        for (Object part : parts) {
            text.append(part).append('\u0000');
        }
        try {
            byte[] digest =
                    MessageDigest.getInstance("SHA-256").digest(text.toString().getBytes(StandardCharsets.UTF_8));
            return Base64.getUrlEncoder().withoutPadding().encodeToString(digest);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("Every Java runtime has SHA-256", e);
        }
    }
}
