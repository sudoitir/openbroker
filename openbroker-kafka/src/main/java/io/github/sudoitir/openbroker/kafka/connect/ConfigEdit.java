package io.github.sudoitir.openbroker.kafka.connect;

import java.util.Collections;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;

/**
 * A change to a connector's settings: values to set and keys to remove. A setting left out is kept as it is, so a
 * secret that is not being changed is never retyped.
 */
public record ConfigEdit(Map<String, String> set, Set<String> remove) {

    public ConfigEdit {
        Objects.requireNonNull(set, "set");
        Objects.requireNonNull(remove, "remove");
        set = Collections.unmodifiableMap(new TreeMap<>(set));
        remove = Collections.unmodifiableSet(new TreeSet<>(remove));
        for (String key : remove) {
            if (set.containsKey(key)) {
                throw new IllegalArgumentException("A setting is set or removed, not both: " + key);
            }
        }
    }

    /** The keys only: the values of an edit may be secrets. */
    @Override
    public String toString() {
        return "ConfigEdit[set=" + set.keySet() + ", remove=" + remove + "]";
    }

    public static ConfigEdit set(Map<String, String> set) {
        return new ConfigEdit(set, Set.of());
    }
}
