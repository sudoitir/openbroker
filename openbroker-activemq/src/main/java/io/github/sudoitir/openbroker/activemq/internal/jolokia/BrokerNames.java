package io.github.sudoitir.openbroker.activemq.internal.jolokia;

import java.net.URI;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import org.jspecify.annotations.Nullable;

/** Broker MBean names resolved per endpoint, shared across clients. */
public final class BrokerNames {

    private final Map<URI, String> names = new ConcurrentHashMap<>();

    @Nullable String get(URI endpoint) {
        return names.get(endpoint);
    }

    void put(URI endpoint, String name) {
        names.put(endpoint, name);
    }

    public void forget(URI endpoint) {
        names.remove(endpoint);
    }
}
