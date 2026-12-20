package io.github.sudoitir.openbroker.activemq.internal.admin;

import static io.github.sudoitir.openbroker.model.Verb.BROWSE;
import static io.github.sudoitir.openbroker.model.Verb.CLOSE;
import static io.github.sudoitir.openbroker.model.Verb.COPY_MESSAGES;
import static io.github.sudoitir.openbroker.model.Verb.COUNT;
import static io.github.sudoitir.openbroker.model.Verb.CREATE;
import static io.github.sudoitir.openbroker.model.Verb.DELETE;
import static io.github.sudoitir.openbroker.model.Verb.DELETE_MESSAGES;
import static io.github.sudoitir.openbroker.model.Verb.GET;
import static io.github.sudoitir.openbroker.model.Verb.LIST;
import static io.github.sudoitir.openbroker.model.Verb.MOVE_MESSAGES;
import static io.github.sudoitir.openbroker.model.Verb.PURGE;
import static io.github.sudoitir.openbroker.model.Verb.RECEIVE;
import static io.github.sudoitir.openbroker.model.Verb.RETRY_MESSAGES;
import static io.github.sudoitir.openbroker.model.Verb.SEND;

import io.github.sudoitir.openbroker.activemq.ActiveMqKinds;
import io.github.sudoitir.openbroker.activemq.internal.Refusals;
import io.github.sudoitir.openbroker.model.AttributeSchema;
import io.github.sudoitir.openbroker.model.AttributeSpec;
import io.github.sudoitir.openbroker.model.Instrument;
import io.github.sudoitir.openbroker.model.Kind;
import io.github.sudoitir.openbroker.model.KindId;
import io.github.sudoitir.openbroker.model.KindLabel;
import io.github.sudoitir.openbroker.model.MetricKeys;
import io.github.sudoitir.openbroker.model.ResourceClass;
import io.github.sudoitir.openbroker.model.StandardAttributes;
import io.github.sudoitir.openbroker.model.Verb;
import java.util.List;
import java.util.Optional;
import java.util.Set;

/** The kinds ActiveMQ Classic has, and the verbs each supports. */
public final class Catalog {

    private static final String MESSAGE = "{message}";

    public static final List<Kind> KINDS = List.of(
            kind(
                    ActiveMqKinds.QUEUE,
                    new KindLabel("Queue", "Queues"),
                    ResourceClass.SUBSCRIPTION,
                    Set.of(
                            LIST,
                            GET,
                            CREATE,
                            DELETE,
                            PURGE,
                            BROWSE,
                            COUNT,
                            SEND,
                            RECEIVE,
                            MOVE_MESSAGES,
                            COPY_MESSAGES,
                            DELETE_MESSAGES,
                            RETRY_MESSAGES),
                    Optional.empty(),
                    List.of(
                            AttributeSpec.config(StandardAttributes.DURABLE.name(), false, false),
                            AttributeSpec.status(StandardAttributes.PAUSED.name()),
                            AttributeSpec.status(ActiveMqKinds.DEAD_LETTER),
                            AttributeSpec.metric(MetricKeys.BACKLOG.name(), Instrument.UP_DOWN_COUNTER, MESSAGE),
                            AttributeSpec.metric(
                                    MetricKeys.CONSUMER_COUNT.name(), Instrument.UP_DOWN_COUNTER, "{consumer}"),
                            AttributeSpec.metric(
                                    MetricKeys.PRODUCER_COUNT.name(), Instrument.UP_DOWN_COUNTER, "{producer}"),
                            AttributeSpec.metric(MetricKeys.IN_FLIGHT.name(), Instrument.UP_DOWN_COUNTER, MESSAGE),
                            AttributeSpec.metric(MetricKeys.ENQUEUED.name(), Instrument.COUNTER, MESSAGE),
                            AttributeSpec.metric(MetricKeys.ACKNOWLEDGED.name(), Instrument.COUNTER, MESSAGE),
                            AttributeSpec.metric(MetricKeys.EXPIRED.name(), Instrument.COUNTER, MESSAGE))),
            kind(
                    ActiveMqKinds.TOPIC,
                    new KindLabel("Topic", "Topics"),
                    ResourceClass.DESTINATION,
                    Set.of(LIST, GET, CREATE, DELETE, SEND),
                    Optional.empty(),
                    List.of(
                            AttributeSpec.metric(
                                    MetricKeys.CONSUMER_COUNT.name(), Instrument.UP_DOWN_COUNTER, "{consumer}"),
                            AttributeSpec.metric(
                                    MetricKeys.PRODUCER_COUNT.name(), Instrument.UP_DOWN_COUNTER, "{producer}"),
                            AttributeSpec.metric(MetricKeys.ENQUEUED.name(), Instrument.COUNTER, MESSAGE),
                            AttributeSpec.metric(MetricKeys.ACKNOWLEDGED.name(), Instrument.COUNTER, MESSAGE),
                            AttributeSpec.metric(MetricKeys.EXPIRED.name(), Instrument.COUNTER, MESSAGE))),
            kind(
                    ActiveMqKinds.DURABLE_SUBSCRIPTION,
                    new KindLabel("Durable subscription", "Durable subscriptions"),
                    ResourceClass.SUBSCRIPTION,
                    Set.of(LIST, GET, CREATE, DELETE, COUNT),
                    Optional.of(ActiveMqKinds.TOPIC),
                    List.of(
                            AttributeSpec.config(StandardAttributes.FILTER.name(), false, false),
                            AttributeSpec.metric(MetricKeys.BACKLOG.name(), Instrument.UP_DOWN_COUNTER, MESSAGE),
                            AttributeSpec.metric(MetricKeys.IN_FLIGHT.name(), Instrument.UP_DOWN_COUNTER, MESSAGE))),
            kind(
                    ActiveMqKinds.CONNECTION,
                    new KindLabel("Connection", "Connections"),
                    ResourceClass.CONNECTION,
                    Set.of(LIST, GET, CLOSE),
                    Optional.empty(),
                    List.of()),
            kind(
                    ActiveMqKinds.CONSUMER,
                    new KindLabel("Consumer", "Consumers"),
                    ResourceClass.CONSUMER,
                    Set.of(LIST, GET),
                    Optional.of(ActiveMqKinds.CONNECTION),
                    List.of()),
            kind(
                    ActiveMqKinds.PRODUCER,
                    new KindLabel("Producer", "Producers"),
                    ResourceClass.PRODUCER,
                    Set.of(LIST, GET),
                    Optional.of(ActiveMqKinds.CONNECTION),
                    List.of()),
            kind(
                    ActiveMqKinds.NETWORK_BRIDGE,
                    new KindLabel("Network bridge", "Network bridges"),
                    ResourceClass.ROUTE,
                    Set.of(LIST),
                    Optional.empty(),
                    List.of(
                            AttributeSpec.status(ActiveMqKinds.NETWORK_CONNECTOR),
                            AttributeSpec.status(ActiveMqKinds.DUPLEX),
                            AttributeSpec.metric(MetricKeys.ENQUEUED.name(), Instrument.COUNTER, MESSAGE),
                            AttributeSpec.metric(MetricKeys.ACKNOWLEDGED.name(), Instrument.COUNTER, MESSAGE))));

    private Catalog() {}

    public static Kind kind(KindId id) {
        return KINDS.stream()
                .filter(k -> k.id().equals(id))
                .findFirst()
                .orElseThrow(() -> Refusals.invalid("ActiveMQ Classic has no kind " + id + "."));
    }

    public static boolean supports(KindId id, Verb verb) {
        return kind(id).supports(verb);
    }

    private static Kind kind(
            KindId id,
            KindLabel label,
            ResourceClass resourceClass,
            Set<Verb> verbs,
            Optional<KindId> parent,
            List<AttributeSpec> attributes) {
        return new Kind(id, label, resourceClass, verbs, parent, new AttributeSchema(attributes), Set.of());
    }
}
