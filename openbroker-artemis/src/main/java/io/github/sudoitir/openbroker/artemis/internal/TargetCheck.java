package io.github.sudoitir.openbroker.artemis.internal;

import io.github.sudoitir.openbroker.BrokerException;
import io.github.sudoitir.openbroker.Deadline;
import io.github.sudoitir.openbroker.Dispatch;
import io.github.sudoitir.openbroker.ErrorReasons;
import io.github.sudoitir.openbroker.Status;
import io.github.sudoitir.openbroker.artemis.ArtemisKinds;
import io.github.sudoitir.openbroker.artemis.JolokiaRequest;
import io.github.sudoitir.openbroker.artemis.JolokiaResponse;
import io.github.sudoitir.openbroker.messaging.BulkNotice;
import io.github.sudoitir.openbroker.messaging.MessageAction;
import io.github.sudoitir.openbroker.model.ResourceId;
import io.github.sudoitir.openbroker.model.ResourcePath;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import org.jspecify.annotations.Nullable;
import tools.jackson.databind.JsonNode;

/** Whether what an action sends messages to can lose them, read before any message is taken (ADR-0059). */
final class TargetCheck {

    private static final String ORIGINAL_QUEUE = "_AMQ_ORIG_QUEUE";

    private static final Set<String> LOSES_OR_FAILS = Set.of("DROP", "FAIL");

    private final Cluster cluster;
    private final NodeHandle node;
    private final Deadline deadline;

    TargetCheck(Cluster cluster, NodeHandle node, Deadline deadline) {
        this.cluster = cluster;
        this.node = node;
        this.deadline = deadline;
    }

    /**
     * Fails {@code FAILED_PRECONDITION} when the action would send a message to a target that can lose it.
     *
     * @param selector the messages it acts on, or empty for every message
     * @param ids the messages it acts on when they were chosen one by one, or null
     */
    void require(
            MessageAction action, ResourceId source, String sourceMBean, String selector, @Nullable List<Long> ids) {
        switch (action) {
            case MessageAction.Move(ResourceId to) -> require(queue(to));
            case MessageAction.Copy(ResourceId to) -> require(queue(to));
            case MessageAction.DeadLetter d -> require(deadLetter(source, sourceMBean));
            case MessageAction.Retry r -> retry(source, sourceMBean, selector, ids);
            case MessageAction.Delete d -> {}
        }
    }

    void require(List<BulkNotice> notices) {
        for (BulkNotice notice : notices) {
            if (notice.refuses()) {
                throw Errors.of(
                        Status.FAILED_PRECONDITION,
                        BulkNotice.TARGET_LIMIT.equals(notice.code())
                                ? ErrorReasons.DESTINATION_FULL
                                : ErrorReasons.PRECONDITION_FAILED,
                        Dispatch.NOT_SENT,
                        node.id(),
                        notice.text(),
                        (Throwable) null);
            }
        }
    }

    /** Without a dead-letter address, or without a queue on it, the broker deletes what is to be dead-lettered. */
    private List<BulkNotice> deadLetter(ResourceId source, String sourceMBean) {
        List<BulkNotice> notices = new ArrayList<>();
        JsonNode settings = settings(sourceMBean, source);
        String address = settings.path("deadLetterAddress").asString("");
        if (address.isEmpty()) {
            notices.add(refuses(
                    ErrorReasons.PRECONDITION_FAILED,
                    "The queue has no dead-letter address: the broker would delete the messages."));
            return notices;
        }
        List<String> queues = cluster.queuesOf(node, address, deadline);
        if (queues.isEmpty() && !settings.path("autoCreateDeadLetterResources").asBoolean(false)) {
            notices.add(refuses(
                    ErrorReasons.PRECONDITION_FAILED,
                    "The dead-letter address " + address + " has no queue: the broker would delete the messages."));
            return notices;
        }
        for (String queue : queues) {
            notices.addAll(queue(new ResourceId(ArtemisKinds.QUEUE, ResourcePath.of(queue))));
        }
        if (queues.isEmpty()) {
            address(settings(ArtemisMessages.addressSettings(sourceMBean, address), source), notices);
        }
        return notices;
    }

    /** A retry sends each message to the queue it came from, so each of those is a target. */
    private void retry(ResourceId source, String sourceMBean, String selector, @Nullable List<Long> ids) {
        JsonNode origins = single(
                        JolokiaRequest.exec(
                                sourceMBean,
                                "countMessages(java.lang.String,java.lang.String)",
                                selector,
                                ORIGINAL_QUEUE),
                        source)
                .valueParsed(cluster.mapper());
        if (origins == null || !origins.isObject()) {
            return;
        }
        Set<String> names = new LinkedHashSet<>(origins.propertyNames());
        if (names.remove("null")) {
            addHidden(source, sourceMBean, selector, names);
        }
        for (String origin : names) {
            List<BulkNotice> notices;
            try {
                notices = queue(new ResourceId(ArtemisKinds.QUEUE, ResourcePath.of(origin)));
            } catch (BrokerException e) {
                if (ErrorReasons.RESOURCE_GONE.equals(e.reason())) {
                    // The broker leaves a message whose queue is gone, or that has no origin, where it is.
                    continue;
                }
                throw e;
            }
            if (notices.stream().anyMatch(BulkNotice::refuses)
                    && (ids == null || anyFrom(source, sourceMBean, origin, ids))) {
                require(notices);
            }
        }
    }

    /**
     * Adds the origins that the broker's groups do not name. Up to 2.33 at least, the messages that came over AMQP are all in
     * the group {@code null}, although a filter finds them by their origin and a browse shows it.
     */
    private void addHidden(ResourceId source, String sourceMBean, String selector, Set<String> names) {
        String known = (selector.isEmpty() ? "" : "(" + selector + ") AND ") + ORIGINAL_QUEUE + " IS NOT NULL";
        while (true) {
            StringBuilder others = new StringBuilder(known);
            names.forEach(name ->
                    others.append(" AND ").append(ORIGINAL_QUEUE).append(" <> ").append(quoted(name)));
            JsonNode rows = single(
                            JolokiaRequest.exec(
                                    sourceMBean, "browse(int,int,java.lang.String)", 1, 1, others.toString()),
                            source)
                    .valueParsed(cluster.mapper());
            if (rows == null || rows.isEmpty()) {
                return;
            }
            Optional<String> origin = origin(rows.get(0).path("StringProperties"));
            if (origin.isEmpty() || !names.add(origin.get())) {
                require(List.of(refuses(
                        ErrorReasons.PRECONDITION_FAILED,
                        "The broker does not say which queue some of the messages came from, so it cannot be told"
                                + " whether that one can lose them.")));
            }
        }
    }

    /** An AMQP message has the property under a prefix that says which of its parts it is from. */
    private static Optional<String> origin(JsonNode properties) {
        for (String name : properties.propertyNames()) {
            if (name.equals(ORIGINAL_QUEUE) || name.endsWith("." + ORIGINAL_QUEUE)) {
                return Optional.of(properties.path(name).asString());
            }
        }
        return Optional.empty();
    }

    private static String quoted(String value) {
        return "'" + value.replace("'", "''") + "'";
    }

    private boolean anyFrom(ResourceId source, String sourceMBean, String origin, List<Long> ids) {
        JsonNode listed = single(
                        JolokiaRequest.exec(
                                sourceMBean, "listMessages(java.lang.String)", ORIGINAL_QUEUE + " = " + quoted(origin)),
                        source)
                .valueParsed(cluster.mapper());
        if (listed != null) {
            for (JsonNode message : listed) {
                if (ids.contains(message.path("messageID").asLong())) {
                    return true;
                }
            }
        }
        return false;
    }

    /** In each refused case the broker answers that it moved the message, or keeps it out of reach until a restart. */
    List<BulkNotice> queue(ResourceId target) {
        List<BulkNotice> notices = new ArrayList<>();
        String mbean = cluster.queueMBean(node, target.name(), deadline);
        JsonNode queue;
        try {
            queue = attributes(
                    mbean, target, "RingSize", "LastValue", "PurgeOnNoConsumers", "Enabled", "ConsumerCount");
        } catch (BrokerException e) {
            if (ErrorReasons.RESOURCE_GONE.equals(e.reason())) {
                cluster.forgetQueue(node, target.name());
            }
            throw e;
        }
        if (queue.path("RingSize").asLong(-1) >= 0) {
            notices.add(refuses(
                    BulkNotice.TARGET_LIMIT,
                    "The target is a ring queue: when it is full it drops its oldest message."));
        }
        if (queue.path("LastValue").asBoolean(false)) {
            notices.add(refuses(
                    ErrorReasons.PRECONDITION_FAILED,
                    "The target is a last-value queue: a message replaces the one with the same key."));
        }
        if (!queue.path("Enabled").asBoolean(true)) {
            notices.add(refuses(
                    ErrorReasons.PRECONDITION_FAILED, "The target is disabled: the broker drops what is moved to it."));
        }
        if (queue.path("PurgeOnNoConsumers").asBoolean(false)
                && queue.path("ConsumerCount").asLong() == 0) {
            notices.add(
                    refuses(
                            ErrorReasons.PRECONDITION_FAILED,
                            "The target keeps messages only while it has a consumer (purge-on-no-consumers), and it has none."));
        }
        address(settings(mbean, target), notices);
        return notices;
    }

    private void address(JsonNode settings, List<BulkNotice> notices) {
        if (LOSES_OR_FAILS.contains(settings.path("addressFullMessagePolicy").asString(""))) {
            notices.add(refuses(
                    BulkNotice.TARGET_LIMIT,
                    "The target's address-full-policy is "
                            + settings.path("addressFullMessagePolicy").asString("")
                            + ": when the address is full, the broker "
                            + fullEffect(
                                    settings.path("addressFullMessagePolicy").asString(""))));
        }
        boolean pageLimit = settings.path("pageLimitBytes").asLong(-1) >= 0
                || settings.path("pageLimitMessages").asLong(-1) >= 0;
        if (pageLimit
                && LOSES_OR_FAILS.contains(
                        settings.path("pageFullMessagePolicy").asString(""))) {
            notices.add(refuses(
                    BulkNotice.TARGET_LIMIT,
                    "The target's page-full-policy is "
                            + settings.path("pageFullMessagePolicy").asString("")
                            + ": when its page limit is reached, the broker "
                            + fullEffect(settings.path("pageFullMessagePolicy").asString(""))));
        }
        if (LOSES_OR_FAILS.contains(settings.path("diskFullMessagePolicy").asString(""))) {
            notices.add(refuses(
                    BulkNotice.TARGET_LIMIT,
                    "The target's disk-full-policy is "
                            + settings.path("diskFullMessagePolicy").asString("")
                            + ": when the disk is full, the broker "
                            + fullEffect(settings.path("diskFullMessagePolicy").asString(""))));
        }
        if (settings.path("expiryDelay").asLong(-1) >= 0
                || settings.path("maxExpiryDelay").asLong(-1) >= 0) {
            notices.add(new BulkNotice(
                    BulkNotice.TARGET_EXPIRES, false, "The target's address settings give messages an expiry time."));
        }
    }

    private static String fullEffect(String policy) {
        return policy.equals("DROP")
                ? "drops a moved message and reports it as moved."
                : "refuses a moved message and keeps it from the source's consumers until it restarts.";
    }

    static BulkNotice refuses(String code, String text) {
        return new BulkNotice(code, true, text);
    }

    JsonNode attributes(String mbean, ResourceId queue, String... names) {
        JsonNode value = single(JolokiaRequest.read(mbean, names), queue).value();
        if (value == null || !value.isObject()) {
            throw Errors.badResponse(node.id(), "The broker did not return the attributes of a queue.", null);
        }
        return value;
    }

    JsonNode settings(String mbean, ResourceId queue) {
        return settings(ArtemisMessages.addressSettings(mbean), queue);
    }

    private JsonNode settings(JolokiaRequest request, ResourceId queue) {
        JsonNode value = single(request, queue).valueParsed(cluster.mapper());
        if (value == null || !value.isObject()) {
            throw Errors.badResponse(node.id(), "The broker did not return the address settings of a queue.", null);
        }
        return value;
    }

    JolokiaResponse single(JolokiaRequest request, ResourceId queue) {
        JolokiaResponse res = cluster.jolokia(node).single(request, deadline, Optional.of(queue));
        if (!res.ok()) {
            throw Errors.refusal(node.id(), res, request.operation() == null ? "read" : request.operation());
        }
        return res;
    }
}
