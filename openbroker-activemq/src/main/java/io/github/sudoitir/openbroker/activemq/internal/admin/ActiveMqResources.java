package io.github.sudoitir.openbroker.activemq.internal.admin;

import io.github.sudoitir.openbroker.BrokerException;
import io.github.sudoitir.openbroker.Deadline;
import io.github.sudoitir.openbroker.Dispatch;
import io.github.sudoitir.openbroker.NodeId;
import io.github.sudoitir.openbroker.NodeOutcome;
import io.github.sudoitir.openbroker.Partial;
import io.github.sudoitir.openbroker.activemq.ActiveMqKinds;
import io.github.sudoitir.openbroker.activemq.JolokiaRequest;
import io.github.sudoitir.openbroker.activemq.JolokiaResponse;
import io.github.sudoitir.openbroker.activemq.internal.NodeHandle;
import io.github.sudoitir.openbroker.activemq.internal.Refusals;
import io.github.sudoitir.openbroker.activemq.internal.Unimplemented;
import io.github.sudoitir.openbroker.activemq.internal.jolokia.JolokiaErrors;
import io.github.sudoitir.openbroker.activemq.internal.jolokia.MBeans;
import io.github.sudoitir.openbroker.activemq.internal.jolokia.NodeJolokia;
import io.github.sudoitir.openbroker.model.Kind;
import io.github.sudoitir.openbroker.model.KindId;
import io.github.sudoitir.openbroker.model.Resource;
import io.github.sudoitir.openbroker.model.ResourceClass;
import io.github.sudoitir.openbroker.model.ResourceId;
import io.github.sudoitir.openbroker.model.ResourcePage;
import io.github.sudoitir.openbroker.model.ResourceQuery;
import io.github.sudoitir.openbroker.model.Resources;
import io.github.sudoitir.openbroker.model.Verb;
import io.github.sudoitir.openbroker.support.Deadlines;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Predicate;
import java.util.regex.Pattern;
import tools.jackson.databind.JsonNode;

/**
 * Lists the broker's destinations, subscriptions, clients and network bridges from the live node of every store
 * group the scope names, that is of every broker of the network. A standby holds no lock and lists nothing, so it is
 * reported as skipped. A list is read whole and then filtered, ordered and paged here:
 * the console offers no paged listing.
 */
public final class ActiveMqResources implements Resources {

    private static final int DEFAULT_PAGE = 200;
    private static final int BATCH = 200;

    private final Cluster cluster;

    ActiveMqResources(Cluster cluster) {
        this.cluster = cluster;
    }

    @Override
    public List<Kind> kinds() {
        return Catalog.KINDS;
    }

    @Override
    public Partial<List<ResourcePage>> read(List<ResourceQuery> queries) {
        Deadline deadline = Deadlines.current(cluster.options());
        List<ResourcePage> pages = new ArrayList<>(queries.size());
        Map<NodeId, NodeOutcome> outcomes = new LinkedHashMap<>();
        Map<NodeId, BrokerException> failures = new LinkedHashMap<>();
        Map<List<NodeId>, List<Cluster.Live>> live = new LinkedHashMap<>();
        for (ResourceQuery query : queries) {
            Partial<ResourcePage> one = read(query, deadline, live);
            pages.add(one.value());
            one.outcomes().forEach((n, o) -> outcomes.merge(n, o, ActiveMqResources::worse));
            failures.putAll(one.failures());
        }
        return new Partial<>(pages, outcomes, failures);
    }

    private static NodeOutcome worse(NodeOutcome a, NodeOutcome b) {
        return a == NodeOutcome.APPLIED || a == NodeOutcome.SKIPPED ? (b == NodeOutcome.SKIPPED ? a : b) : a;
    }

    private Partial<ResourcePage> read(
            ResourceQuery query, Deadline deadline, Map<List<NodeId>, List<Cluster.Live>> live) {
        if (!query.orderBy().isEmpty()) {
            throw Refusals.invalid("ActiveMQ Classic lists in its own order; this kind declares no ordering.");
        }
        KindId kind = kindOf(query);
        if (!Catalog.supports(kind, Verb.LIST)) {
            throw Unimplemented.of("list " + kind);
        }
        List<NodeHandle> scoped = cluster.context().nodes(query.scope());
        List<NodeId> key = scoped.stream().map(NodeHandle::id).toList();
        Map<NodeId, NodeOutcome> outcomes = new LinkedHashMap<>();
        Map<NodeId, BrokerException> failures = new LinkedHashMap<>();
        scoped.forEach(n -> outcomes.put(n.id(), NodeOutcome.SKIPPED));
        List<Cluster.Live> lives = live.computeIfAbsent(key, k -> cluster.live(deadline, scoped));
        Instant now = cluster.options().clock().instant();
        List<Resource> rows = new ArrayList<>();
        for (Cluster.Live group : lives) {
            Cluster.Management management = group.management();
            if (management == null) {
                for (NodeHandle n : group.nodes()) {
                    outcomes.put(n.id(), NodeOutcome.FAILED);
                    failures.put(n.id(), group.failure().at(n.id()));
                }
                continue;
            }
            NodeId node = management.node().id();
            try {
                NodeJolokia jolokia = new NodeJolokia(management.client(), () -> deadline);
                rows.addAll(keep(query, ListRows.parse(kind, mbeans(kind, jolokia), node, now)));
                outcomes.put(node, NodeOutcome.APPLIED);
            } catch (BrokerException e) {
                BrokerException at = e.at(node);
                outcomes.put(node, at.dispatch() == Dispatch.IN_DOUBT ? NodeOutcome.IN_DOUBT : NodeOutcome.FAILED);
                failures.put(node, at);
            }
        }
        rows.sort(Comparator.comparing(Resource::id));
        return new Partial<>(page(query, rows), outcomes, failures);
    }

    private static ResourcePage page(ResourceQuery query, List<Resource> rows) {
        boolean paged = query.limit() > 0 || query.continueToken().isPresent();
        if (!paged) {
            return new ResourcePage(rows, Optional.empty());
        }
        int size = query.limit() > 0 ? query.limit() : DEFAULT_PAGE;
        int from = query.continueToken().map(ActiveMqResources::offset).orElse(0);
        int to = (int) Math.min((long) from + size, rows.size());
        List<Resource> slice = from >= rows.size() ? List.of() : rows.subList(from, to);
        return new ResourcePage(slice, to < rows.size() ? Optional.of(String.valueOf(to)) : Optional.empty());
    }

    private static int offset(String token) {
        try {
            int offset = Integer.parseInt(token);
            if (offset >= 0) {
                return offset;
            }
        } catch (NumberFormatException e) {
            // reported below
        }
        throw Refusals.invalid("Not a continue token: " + token);
    }

    /** The MBeans of one kind by object name, each with its attributes. */
    static Map<String, JsonNode> mbeans(KindId kind, NodeJolokia jolokia) {
        String broker = jolokia.brokerName();
        List<String> names;
        if (kind.equals(ActiveMqKinds.QUEUE)) {
            names = jolokia.search(MBeans.queuesPattern(broker));
        } else if (kind.equals(ActiveMqKinds.TOPIC)) {
            names = jolokia.search(MBeans.topicsPattern(broker));
        } else if (kind.equals(ActiveMqKinds.CONNECTION)) {
            names = jolokia.search(MBeans.connectionsPattern(broker));
        } else if (kind.equals(ActiveMqKinds.CONSUMER)) {
            names = jolokia.search(MBeans.consumersPattern(broker));
        } else if (kind.equals(ActiveMqKinds.PRODUCER)) {
            names = jolokia.search(MBeans.producersPattern(broker));
        } else if (kind.equals(ActiveMqKinds.NETWORK_BRIDGE)) {
            names = new ArrayList<>();
            for (String pattern : MBeans.networkBridgesPatterns(broker)) {
                names.addAll(jolokia.search(pattern));
            }
        } else {
            names = durableSubscribers(jolokia);
        }
        Map<String, JsonNode> out = new LinkedHashMap<>();
        for (int from = 0; from < names.size(); from += BATCH) {
            List<String> chunk = names.subList(from, Math.min(names.size(), from + BATCH));
            List<JolokiaResponse> answers =
                    jolokia.batch(chunk.stream().map(JolokiaRequest::readAll).toList());
            for (int i = 0; i < chunk.size() && i < answers.size(); i++) {
                JolokiaResponse answer = answers.get(i);
                if (answer.ok() && answer.value() != null && answer.value().isObject()) {
                    out.put(chunk.get(i), answer.value());
                } else if (answer.status() != 404) {
                    throw JolokiaErrors.refusal(jolokia.node(), answer, "list");
                }
            }
        }
        return out;
    }

    private static List<String> durableSubscribers(NodeJolokia jolokia) {
        JolokiaResponse response = jolokia.readBroker("DurableTopicSubscribers", "InactiveDurableTopicSubscribers");
        if (!response.ok()) {
            throw JolokiaErrors.refusal(jolokia.node(), response, "list");
        }
        List<String> names = new ArrayList<>();
        for (String attribute : List.of("DurableTopicSubscribers", "InactiveDurableTopicSubscribers")) {
            JsonNode list = response.value() == null ? null : response.value().get(attribute);
            if (list != null && list.isArray()) {
                list.forEach(e -> {
                    String name = e.isObject() ? e.path("objectName").asString("") : e.asString("");
                    if (!name.isEmpty()) {
                        names.add(name);
                    }
                });
            }
        }
        return names;
    }

    private static List<Resource> keep(ResourceQuery query, List<Resource> rows) {
        Predicate<String> names = names(query);
        return rows.stream()
                .filter(r -> names.test(r.id().name()))
                .filter(r ->
                        query.fieldSelector().entrySet().stream().allMatch(e -> matches(r, e.getKey(), e.getValue())))
                .toList();
    }

    private static Predicate<String> names(ResourceQuery query) {
        Optional<String> glob = query.namePattern();
        if (glob.isEmpty()) {
            return n -> true;
        }
        StringBuilder regex = new StringBuilder();
        for (char c : glob.get().toCharArray()) {
            switch (c) {
                case '*' -> regex.append(".*");
                case '?' -> regex.append('.');
                default -> regex.append(Pattern.quote(String.valueOf(c)));
            }
        }
        Pattern p = Pattern.compile(regex.toString());
        return n -> p.matcher(n).matches();
    }

    private static boolean matches(Resource r, String attribute, String expected) {
        Object actual = r.attributes().raw(attribute).orElse(null);
        if (actual instanceof ResourceId id) {
            return Objects.equals(id.format(), expected) || Objects.equals(id.name(), expected);
        }
        return actual != null && Objects.equals(actual.toString(), expected);
    }

    static KindId kindOf(ResourceQuery query) {
        return query.kind().orElseGet(() -> kindOf(query.resourceClass().orElseThrow()));
    }

    private static KindId kindOf(ResourceClass resourceClass) {
        return switch (resourceClass) {
            case ROUTE -> ActiveMqKinds.NETWORK_BRIDGE;
            case SUBSCRIPTION -> ActiveMqKinds.QUEUE;
            case DESTINATION -> ActiveMqKinds.TOPIC;
            case CONNECTION -> ActiveMqKinds.CONNECTION;
            case CONSUMER -> ActiveMqKinds.CONSUMER;
            case PRODUCER -> ActiveMqKinds.PRODUCER;
            case NAMESPACE,
                    PARTITION,
                    CONSUMER_GROUP,
                    POLICY,
                    ACCESS_RULE,
                    PRINCIPAL,
                    CHANNEL,
                    TRANSACTION,
                    CONFIGURATION -> throw Unimplemented.of("hold a " + resourceClass);
        };
    }
}
