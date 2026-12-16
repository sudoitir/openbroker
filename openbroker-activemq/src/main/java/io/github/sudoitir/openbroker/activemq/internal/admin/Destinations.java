package io.github.sudoitir.openbroker.activemq.internal.admin;

import io.github.sudoitir.openbroker.BrokerException;
import io.github.sudoitir.openbroker.Dispatch;
import io.github.sudoitir.openbroker.ErrorInfo;
import io.github.sudoitir.openbroker.ErrorReasons;
import io.github.sudoitir.openbroker.NodeId;
import io.github.sudoitir.openbroker.Status;
import io.github.sudoitir.openbroker.activemq.JolokiaRequest;
import io.github.sudoitir.openbroker.activemq.JolokiaResponse;
import io.github.sudoitir.openbroker.activemq.internal.jolokia.JolokiaErrors;
import io.github.sudoitir.openbroker.activemq.internal.jolokia.MBeans;
import io.github.sudoitir.openbroker.activemq.internal.jolokia.NodeJolokia;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import tools.jackson.databind.JsonNode;

/**
 * Finds the MBean of a destination. A name made of letters, digits, dots, dashes and underscores is its own
 * object name part; any other name is encoded by the broker in ways that differ by character (a colon becomes an
 * underscore, an asterisk an entity), so it is found by listing the broker's destinations and comparing the
 * {@code Name} attribute, never by building a name.
 */
final class Destinations {

    private Destinations() {}

    /** The object name of a queue, which may not exist. */
    static Optional<String> queue(NodeJolokia jolokia, String name) {
        return find(jolokia, "Queues", name, true);
    }

    static Optional<String> topic(NodeJolokia jolokia, String name) {
        return find(jolokia, "Topics", name, false);
    }

    private static Optional<String> find(NodeJolokia jolokia, String attribute, String name, boolean queue) {
        String broker = jolokia.brokerName();
        if (MBeans.plain(name)) {
            return Optional.of(queue ? MBeans.queue(broker, name) : MBeans.topic(broker, name));
        }
        JolokiaResponse listed = jolokia.readBroker(attribute);
        if (!listed.ok()) {
            throw JolokiaErrors.refusal(jolokia.node(), listed, "list destinations");
        }
        JsonNode objectNames = listed.value() == null ? null : listed.value().get(attribute);
        List<String> candidates = new ArrayList<>();
        if (objectNames != null && objectNames.isArray()) {
            objectNames.forEach(
                    e -> candidates.add(e.isObject() ? e.path("objectName").asString("") : e.asString("")));
        }
        if (candidates.isEmpty()) {
            return Optional.empty();
        }
        List<JolokiaResponse> names = jolokia.batch(
                candidates.stream().map(c -> JolokiaRequest.read(c, "Name")).toList());
        for (int i = 0; i < candidates.size() && i < names.size(); i++) {
            JolokiaResponse answer = names.get(i);
            if (answer.ok() && name.equals(answer.attribute("Name").asString(""))) {
                return Optional.of(candidates.get(i));
            }
        }
        return Optional.empty();
    }

    /** The attributes of an MBean, or empty when the broker has none by that name. */
    static Optional<JsonNode> state(NodeJolokia jolokia, String mbean) {
        JolokiaResponse response = jolokia.single(JolokiaRequest.readAll(mbean));
        if (response.ok() && response.value() != null && response.value().isObject()) {
            return Optional.of(response.value());
        }
        if (response.status() == 404
                || (response.errorType() != null && response.errorType().contains(JolokiaErrors.MBEAN_ABSENT))) {
            return Optional.empty();
        }
        throw JolokiaErrors.refusal(jolokia.node(), response, "read " + mbean);
    }

    /** Raised when a queue or topic the caller names is not on the broker. */
    static BrokerException gone(NodeId node, String what, String name) {
        return new BrokerException(
                Status.NOT_FOUND,
                ErrorInfo.of(ErrorReasons.RESOURCE_GONE),
                Dispatch.REJECTED,
                node,
                "The " + what + " " + name + " is not on this broker.");
    }
}
