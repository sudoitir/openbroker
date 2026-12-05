package io.github.sudoitir.openbroker.kafka.admin;

import io.github.sudoitir.openbroker.BrokerException;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import org.apache.kafka.clients.admin.Config;
import org.apache.kafka.clients.admin.ConfigEntry;
import org.apache.kafka.clients.admin.DescribeConfigsOptions;
import org.apache.kafka.common.config.ConfigResource;

/** The dead-letter topics that share groups name, read for a whole page of groups in one call. */
final class DeadLetters {

    /** The group setting that names the topic the broker sends rejected and released records to. */
    static final String TOPIC_CONFIG = "errors.deadletterqueue.topic.name";

    private DeadLetters() {}

    /**
     * The topic each share group names, by group id. A group that names none is left out, and so is
     * every group when the configurations cannot be read (an account that may not describe them, a
     * cluster that does not know them): the listing does not fail for it.
     */
    static Map<String, String> of(Context context, Collection<String> shareGroups) {
        if (shareGroups.isEmpty()) {
            return Map.of();
        }
        Map<ConfigResource, String> asked = new LinkedHashMap<>();
        shareGroups.forEach(g -> asked.put(new ConfigResource(ConfigResource.Type.GROUP, g), g));
        try {
            Map<ConfigResource, Config> all = context.await()
                    .get(context.admin()
                            .describeConfigs(
                                    asked.keySet(),
                                    new DescribeConfigsOptions()
                                            .timeoutMs(context.await().timeoutMs()))
                            .all());
            return topics(all, asked);
        } catch (BrokerException _) {
            return Map.of();
        }
    }

    /** The non-blank dead-letter topic in each configuration, keyed by the group's id. */
    static Map<String, String> topics(Map<ConfigResource, Config> configs, Map<ConfigResource, String> groups) {
        Map<String, String> out = new HashMap<>();
        configs.forEach((resource, config) -> {
            ConfigEntry entry = config.get(TOPIC_CONFIG);
            if (entry != null && entry.value() != null && !entry.value().isBlank()) {
                out.put(groups.getOrDefault(resource, resource.name()), entry.value());
            }
        });
        return out;
    }
}
