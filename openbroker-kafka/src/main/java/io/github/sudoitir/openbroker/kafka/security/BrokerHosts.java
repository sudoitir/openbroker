package io.github.sudoitir.openbroker.kafka.security;

import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.regex.Pattern;

/** The hosts a connection may reach: exact names, and {@code *.} with a domain for every name below it. */
public record BrokerHosts(List<String> patterns) {

    private static final Pattern FORM = Pattern.compile("(?:\\*\\.)?[a-z0-9_-]+(?:\\.[a-z0-9_-]+)*+");

    public BrokerHosts {
        patterns = List.copyOf(patterns);
    }

    /** @throws IllegalArgumentException when an entry is neither a name nor {@code *.} and a domain */
    public static BrokerHosts parse(String text) {
        List<String> patterns = Arrays.stream(text.split(",", -1))
                .map(entry -> entry.strip().toLowerCase(Locale.ROOT))
                .toList();
        for (String pattern : patterns) {
            if (!FORM.matcher(pattern).matches()) {
                throw new IllegalArgumentException(
                        "\"" + pattern + "\" is neither a host name nor *. and a domain, such as *.example.com");
            }
        }
        return new BrokerHosts(patterns);
    }

    public boolean allow(String host) {
        String name = host.toLowerCase(Locale.ROOT);
        return patterns.stream()
                .anyMatch(p -> p.startsWith("*.")
                        ? name.endsWith(p.substring(1)) && name.length() >= p.length()
                        : name.equals(p));
    }
}
