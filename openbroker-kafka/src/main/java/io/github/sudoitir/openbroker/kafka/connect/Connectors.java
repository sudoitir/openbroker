package io.github.sudoitir.openbroker.kafka.connect;

import java.util.List;

/**
 * The connectors of one Connect cluster, failed first and then by name.
 *
 * @param items at most the number asked for
 * @param total how many connectors the cluster has
 */
public record Connectors(List<Connector> items, int total) {

    public Connectors {
        items = List.copyOf(items);
    }

    public boolean truncated() {
        return items.size() < total;
    }
}
