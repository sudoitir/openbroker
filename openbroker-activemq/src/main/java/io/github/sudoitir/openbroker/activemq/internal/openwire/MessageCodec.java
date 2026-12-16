package io.github.sudoitir.openbroker.activemq.internal.openwire;

import io.github.sudoitir.openbroker.NodeId;
import io.github.sudoitir.openbroker.activemq.internal.Refusals;
import io.github.sudoitir.openbroker.activemq.internal.Unimplemented;
import io.github.sudoitir.openbroker.messaging.Blob;
import io.github.sudoitir.openbroker.messaging.JmsExtension;
import io.github.sudoitir.openbroker.messaging.MessageHeaders;
import io.github.sudoitir.openbroker.messaging.MessagePart;
import io.github.sudoitir.openbroker.messaging.MessageRef;
import io.github.sudoitir.openbroker.messaging.OutboundMessage;
import io.github.sudoitir.openbroker.messaging.PropertyValue;
import io.github.sudoitir.openbroker.model.Attributes;
import io.github.sudoitir.openbroker.model.ResourceId;
import io.github.sudoitir.openbroker.model.Shard;
import jakarta.jms.DeliveryMode;
import jakarta.jms.Destination;
import jakarta.jms.JMSException;
import jakarta.jms.Message;
import jakarta.jms.Session;
import java.io.IOException;
import java.time.Clock;
import java.time.Instant;
import java.util.Collections;
import java.util.Enumeration;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import org.apache.activemq.command.ActiveMQDestination;
import org.apache.activemq.command.ActiveMQMessage;
import org.apache.activemq.command.ActiveMQQueue;
import org.apache.activemq.command.ActiveMQTopic;

/**
 * JMS messages and the SDK's. Headers map as the JMS header they are ({@code JMSMessageID} to the id, {@code
 * JMSXGroupID} to the group, the redelivery counter plus one to the delivery count); the content type, which JMS has
 * no header for, travels as a property of its own. A message read and sent again keeps its JMS type, its properties
 * and its body.
 */
public final class MessageCodec {

    /** The property that carries a message's content type, since JMS has no header for it. */
    public static final String CONTENT_TYPE = "openbroker.content_type";

    private static final String GROUP_ID = "JMSXGroupID";
    private static final int DEFAULT_PRIORITY = 4;

    private MessageCodec() {}

    /** A message ready to send: its JMS form and what the producer sets with it. */
    public record Outgoing(Message message, int deliveryMode, int priority, long timeToLive) {}

    /**
     * The SDK's message for {@code message}.
     *
     * @param source the subscription it was read from
     * @param maxBodyBytes the most body bytes to keep; a longer body is cut and marked
     */
    public static io.github.sudoitir.openbroker.messaging.Message read(
            Message message, ResourceId source, NodeId node, long maxBodyBytes) throws JMSException, IOException {
        Bodies.Read body = Bodies.read(message, maxBodyBytes);
        MessageHeaders.Builder headers = MessageHeaders.builder();
        String id = message.getJMSMessageID();
        headers.id(id)
                .correlationId(message.getJMSCorrelationID())
                .type(message.getJMSType())
                .priority(message.getJMSPriority())
                .durable(message.getJMSDeliveryMode() == DeliveryMode.PERSISTENT)
                .contentType(body.contentType());
        if (message.getJMSTimestamp() > 0) {
            headers.producedAt(Instant.ofEpochMilli(message.getJMSTimestamp()));
        }
        if (message.getJMSExpiration() > 0) {
            headers.expiresAt(Instant.ofEpochMilli(message.getJMSExpiration()));
        }
        Destination replyTo = message.getJMSReplyTo();
        if (replyTo != null) {
            headers.replyTo(name(replyTo));
        }
        if (message instanceof ActiveMQMessage active) {
            headers.deliveryCount(active.getRedeliveryCounter() + 1).groupId(active.getGroupID());
            if (active.getOriginalDestination() != null) {
                headers.origin(active.getOriginalDestination().getQualifiedName());
            }
        }
        Map<String, PropertyValue> properties = properties(message, headers);
        Set<MessagePart> truncated = body.truncated() ? Set.of(MessagePart.BODY) : Set.of();
        Attributes jms = Attributes.builder()
                .putRaw(JmsExtension.MESSAGE_TYPE, body.type())
                .build();
        return new io.github.sudoitir.openbroker.messaging.Message(
                new MessageRef(source, Shard.node(node), Objects.toString(id, "")),
                headers.build(),
                properties,
                body.body(),
                truncated,
                Map.of(JmsExtension.NAMESPACE, jms));
    }

    private static String name(Destination destination) {
        return destination instanceof ActiveMQDestination active ? active.getQualifiedName() : destination.toString();
    }

    private static Map<String, PropertyValue> properties(Message message, MessageHeaders.Builder headers)
            throws JMSException {
        Map<String, PropertyValue> out = new LinkedHashMap<>();
        for (String name : Collections.list((Enumeration<?>) message.getPropertyNames()).stream()
                .map(Object::toString)
                .toList()) {
            if (name.startsWith("JMSX") || name.startsWith("JMS_")) {
                continue;
            }
            Object value = message.getObjectProperty(name);
            if (name.equals(CONTENT_TYPE)) {
                headers.contentType(String.valueOf(value));
            } else if (value != null) {
                out.put(name, value(value));
            }
        }
        return out;
    }

    private static PropertyValue value(Object value) {
        return switch (value) {
            case Boolean v -> new PropertyValue.OfBoolean(v);
            case Byte v -> new PropertyValue.OfByte(v);
            case Short v -> new PropertyValue.OfShort(v);
            case Integer v -> new PropertyValue.OfInt(v);
            case Long v -> new PropertyValue.OfLong(v);
            case Float v -> new PropertyValue.OfFloat(v);
            case Double v -> new PropertyValue.OfDouble(v);
            case byte[] v -> new PropertyValue.OfBytes(Blob.of(v));
            default -> new PropertyValue.OfString(value.toString());
        };
    }

    /**
     * The JMS message for {@code message}.
     *
     * @param ceiling the most bytes of a streamed body that is held in memory
     */
    public static Outgoing write(Session session, OutboundMessage message, Clock clock, long ceiling)
            throws JMSException {
        MessageHeaders h = message.headers();
        if (h.deduplicationId().isPresent()) {
            throw Refusals.invalid("ActiveMQ Classic does not deduplicate: a message cannot carry a deduplication id.");
        }
        if (h.key().isPresent()) {
            throw Refusals.invalid("ActiveMQ Classic messages have no record key.");
        }
        if (h.deliverAt().isPresent()) {
            throw Unimplemented.of("deliver a message at a given time without the broker's scheduler");
        }
        Optional<Integer> type = message.extensions()
                .getOrDefault(JmsExtension.NAMESPACE, Attributes.empty())
                .raw(JmsExtension.MESSAGE_TYPE)
                .filter(Number.class::isInstance)
                .map(n -> ((Number) n).intValue());
        Message out = Bodies.write(session, message.body(), type, ceiling);
        h.correlationId().ifPresent(v -> set(() -> out.setJMSCorrelationID(v)));
        h.type().ifPresent(v -> set(() -> out.setJMSType(v)));
        if (h.replyTo().isPresent()) {
            out.setJMSReplyTo(destination(h.replyTo().get()));
        }
        if (h.groupId().isPresent()) {
            out.setStringProperty(GROUP_ID, h.groupId().get());
        }
        if (h.contentType().isPresent()) {
            out.setStringProperty(CONTENT_TYPE, h.contentType().get());
        }
        for (Map.Entry<String, PropertyValue> p : message.properties().entrySet()) {
            property(out, p.getKey(), p.getValue());
        }
        int priority = h.priority().orElse(DEFAULT_PRIORITY);
        if (priority < 0 || priority > 9) {
            throw Refusals.invalid("A priority is 0 to 9.");
        }
        long ttl = 0;
        if (h.expiresAt().isPresent()) {
            ttl = Math.max(1, h.expiresAt().get().toEpochMilli() - clock.millis());
        }
        int mode = h.durable().orElse(true) ? DeliveryMode.PERSISTENT : DeliveryMode.NON_PERSISTENT;
        return new Outgoing(out, mode, priority, ttl);
    }

    @FunctionalInterface
    private interface Setter {
        void run() throws JMSException;
    }

    private static void set(Setter setter) {
        try {
            setter.run();
        } catch (JMSException e) {
            throw Refusals.invalid("The message header is not accepted: " + e.getMessage());
        }
    }

    private static void property(Message message, String name, PropertyValue value) throws JMSException {
        if (name.isBlank() || name.startsWith("JMS")) {
            throw Refusals.invalid("A property name cannot be blank or start with JMS: those are the system's.");
        }
        switch (value) {
            case PropertyValue.OfBoolean v -> message.setBooleanProperty(name, v.value());
            case PropertyValue.OfByte v -> message.setByteProperty(name, v.value());
            case PropertyValue.OfShort v -> message.setShortProperty(name, v.value());
            case PropertyValue.OfInt v -> message.setIntProperty(name, v.value());
            case PropertyValue.OfLong v -> message.setLongProperty(name, v.value());
            case PropertyValue.OfFloat v -> message.setFloatProperty(name, v.value());
            case PropertyValue.OfDouble v -> message.setDoubleProperty(name, v.value());
            case PropertyValue.OfString v -> message.setStringProperty(name, v.value());
            case PropertyValue.OfBytes v ->
                throw Refusals.invalid("ActiveMQ Classic properties are numbers, booleans or text, not bytes.");
        }
    }

    /** A queue or topic from the text a reply-to header holds: {@code queue://name}, {@code topic://name} or a name. */
    static Destination destination(String text) {
        if (text.startsWith("topic://")) {
            return new ActiveMQTopic(DestinationNames.plain("topic", text.substring("topic://".length())));
        }
        String name = text.startsWith("queue://") ? text.substring("queue://".length()) : text;
        return new ActiveMQQueue(DestinationNames.plain("queue", name));
    }
}
