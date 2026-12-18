package io.github.sudoitir.openbroker.kafka.connect;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;

/**
 * Which connector settings are secrets. A setting is one when the plugin types it {@code PASSWORD} (read from
 * Connect's validation endpoint) or when its name says so. The name rule is narrow on purpose: a bare {@code key}
 * would mask {@code key.converter}.
 */
final class Sensitivity {

    private static final Pattern NAME = Pattern.compile(
            "password|passwd|secret|token|credential|jaas|api[._-]?key|access[._-]?key|private[._-]?key|secret[._-]?key");
    private static final Pattern REFERENCE = Pattern.compile("\\$\\{[^}]+}");
    private static final String MASK = "****";

    /** What could be a secret when no plugin can say: a key, a certificate, an authentication detail, a pin, a salt. */
    private static final Pattern GUESS =
            Pattern.compile("key|cert|pem|auth|pass|salt|bearer|signature|sasl\\.|ssl\\.|(^|[._-])pin($|[._-])");

    /** A converter's name is no secret, though it has "key" in it. */
    private static final Pattern CONVERTER = Pattern.compile("(key|value|header)\\.converter.*");

    private final Set<String> typed;
    private final boolean conservative;

    /** @param typed the keys the plugin types as passwords */
    Sensitivity(Set<String> typed) {
        this(typed, false);
    }

    private Sensitivity(Set<String> typed, boolean conservative) {
        this.typed = Set.copyOf(typed);
        this.conservative = conservative;
    }

    /**
     * For a plugin that cannot be asked its types: the name rule and, on top of it, anything that could be a secret. It
     * errs towards masking, because nothing says what the plugin types as a password.
     */
    static Sensitivity conservative() {
        return new Sensitivity(Set.of(), true);
    }

    /** These typed keys and {@code more}. */
    Sensitivity and(Set<String> more) {
        Set<String> all = new HashSet<>(typed);
        all.addAll(more);
        return new Sensitivity(all, conservative);
    }

    static boolean sensitiveName(String key) {
        return NAME.matcher(key.toLowerCase(Locale.ROOT)).find();
    }

    boolean isSensitive(String key) {
        if (typed.contains(key) || sensitiveName(key)) {
            return true;
        }
        String lower = key.toLowerCase(Locale.ROOT);
        return conservative
                && !CONVERTER.matcher(lower).matches()
                && GUESS.matcher(lower).find();
    }

    /** A value is a reference when it is, as a whole, a config provider's placeholder. */
    static boolean isReference(String value) {
        return REFERENCE.matcher(value).matches();
    }

    /** {@code value} as it may leave the driver. */
    ConfigValue classify(String key, String value) {
        if (isReference(value)) {
            return new ConfigValue.Reference(value);
        }
        return isSensitive(key) ? new ConfigValue.Masked() : new ConfigValue.Plain(value);
    }

    /** The secret values in {@code config}, which no message or trace may carry. */
    List<String> secrets(Map<String, String> config) {
        List<String> out = new ArrayList<>();
        config.forEach((key, value) -> {
            if (!value.isEmpty() && !isReference(value) && isSensitive(key)) {
                out.add(value);
            }
        });
        return out;
    }

    /**
     * {@code text} with every secret replaced. A short secret is replaced only where it stands as its own word, so it
     * does not eat ordinary text.
     */
    static String scrub(String text, List<String> secrets) {
        String out = text;
        for (String secret : secrets) {
            out = secret.length() >= 4 ? out.replace(secret, MASK) : replaceWord(out, secret);
        }
        return out;
    }

    private static String replaceWord(String text, String secret) {
        StringBuilder out = new StringBuilder();
        int i = 0;
        while (i < text.length()) {
            boolean here = text.startsWith(secret, i)
                    && (i == 0 || !word(text.charAt(i - 1)))
                    && (i + secret.length() >= text.length() || !word(text.charAt(i + secret.length())));
            if (here) {
                out.append(MASK);
                i += secret.length();
            } else {
                out.append(text.charAt(i));
                i++;
            }
        }
        return out.toString();
    }

    private static boolean word(char c) {
        return Character.isLetterOrDigit(c) || c == '_';
    }
}
