package io.github.sudoitir.openbroker.rabbitmq.admin;

import io.github.sudoitir.openbroker.model.Attributes;
import io.github.sudoitir.openbroker.model.KindId;
import io.github.sudoitir.openbroker.model.Resource;
import io.github.sudoitir.openbroker.model.ResourceId;
import java.util.List;
import java.util.Set;
import tools.jackson.databind.JsonNode;

/** Reads what decides whether a cluster can be upgraded: its deprecated features and its feature flags. */
final class Upgrades {

    private final RabbitMqCluster cluster;

    Upgrades(RabbitMqCluster cluster) {
        this.cluster = cluster;
    }

    /** @param used the names of the features that the cluster found in use */
    Resource deprecated(JsonNode json, Set<String> used) {
        Attributes.Builder attributes = Attributes.builder();
        put(attributes, RabbitMqKinds.PHASE, json, "deprecation_phase");
        attributes.putRaw(RabbitMqKinds.IN_USE, used.contains(json.path("name").asString()));
        put(attributes, RabbitMqKinds.DOC_URL, json, "doc_url");
        return resource(RabbitMqKinds.DEPRECATED_FEATURE, json, attributes);
    }

    Resource flag(JsonNode json) {
        Attributes.Builder attributes = Attributes.builder();
        put(attributes, RabbitMqKinds.FLAG_STATE, json, "state");
        put(attributes, RabbitMqKinds.STABILITY, json, "stability");
        put(attributes, RabbitMqKinds.DESCRIPTION, json, "desc");
        put(attributes, RabbitMqKinds.DOC_URL, json, "doc_url");
        return resource(RabbitMqKinds.FEATURE_FLAG, json, attributes);
    }

    private static void put(Attributes.Builder attributes, String key, JsonNode json, String field) {
        String value = json.path(field).asString("");
        if (!value.isBlank()) {
            attributes.putRaw(key, value);
        }
    }

    private Resource resource(KindId kind, JsonNode json, Attributes.Builder attributes) {
        return new Resource(
                ResourceId.of(kind.value(), json.path("name").asString()),
                attributes.build(),
                List.of(),
                ReadSupport.onCluster(),
                cluster.options().clock().instant());
    }
}
