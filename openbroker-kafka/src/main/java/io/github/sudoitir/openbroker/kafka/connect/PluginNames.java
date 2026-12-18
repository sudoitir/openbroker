package io.github.sudoitir.openbroker.kafka.connect;

import java.util.Collection;
import java.util.List;
import java.util.Optional;

/**
 * The names a connector class can be given as. Connect accepts the full class name, the simple class name, and the simple
 * name without its {@code Connector} suffix (for {@code FileStreamSinkConnector}: {@code FileStreamSinkConnector} and
 * {@code FileStreamSink}). A short name that more than one installed class answers to is ambiguous, and matches none.
 */
final class PluginNames {

    private static final String SUFFIX = "Connector";

    private PluginNames() {}

    /** The full class {@code given} names among {@code classes}, or empty when it names none or more than one. */
    static Optional<String> match(String given, Collection<String> classes) {
        if (given.isBlank()) {
            return Optional.empty();
        }
        if (classes.contains(given)) {
            return Optional.of(given);
        }
        List<String> named = classes.stream()
                .distinct()
                .filter(full -> simple(full).equals(given) || pruned(full).equals(given))
                .toList();
        return named.size() == 1 ? Optional.of(named.get(0)) : Optional.empty();
    }

    static String simple(String full) {
        int cut = Math.max(full.lastIndexOf('.'), full.lastIndexOf('$'));
        return full.substring(cut + 1);
    }

    static String pruned(String full) {
        String simple = simple(full);
        return simple.length() > SUFFIX.length() && simple.endsWith(SUFFIX)
                ? simple.substring(0, simple.length() - SUFFIX.length())
                : simple;
    }
}
