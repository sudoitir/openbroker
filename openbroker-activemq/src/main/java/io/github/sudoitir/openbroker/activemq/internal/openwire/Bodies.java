package io.github.sudoitir.openbroker.activemq.internal.openwire;

import io.github.sudoitir.openbroker.activemq.internal.Refusals;
import io.github.sudoitir.openbroker.messaging.Blob;
import io.github.sudoitir.openbroker.messaging.JmsExtension;
import io.github.sudoitir.openbroker.messaging.MessageBody;
import jakarta.jms.BytesMessage;
import jakarta.jms.JMSException;
import jakarta.jms.MapMessage;
import jakarta.jms.Message;
import jakarta.jms.ObjectMessage;
import jakarta.jms.Session;
import jakarta.jms.StreamMessage;
import jakarta.jms.TextMessage;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Optional;
import java.util.zip.InflaterInputStream;
import org.apache.activemq.command.ActiveMQMessage;
import org.apache.activemq.util.ByteSequence;
import org.jspecify.annotations.Nullable;

/**
 * Message bodies. A body is the payload: a text message's text as UTF-8, a bytes message's bytes. An object, map or
 * stream message is carried as the opaque bytes the broker holds, with its JMS type in the {@code jms} extension, and
 * is never deserialized: {@code getObject()} is not called anywhere in the driver. Sending one is refused, because
 * writing bytes back would not make the same message.
 */
public final class Bodies {

    /** What was read of a body. */
    public record Read(
            MessageBody body,
            int type,
            boolean truncated,
            @Nullable String contentType) {}

    /** The content type an opaque object message carries. */
    public static final String OBJECT_CONTENT_TYPE = "application/x-java-serialized-object";

    private Bodies() {}

    /**
     * The body of {@code message}, at most {@code maxBytes} bytes of it.
     *
     * @throws IOException when a compressed body does not inflate
     */
    public static Read read(Message message, long maxBytes) throws JMSException, IOException {
        return switch (message) {
            case TextMessage text -> text(text, maxBytes);
            case BytesMessage bytes -> bytes(bytes, maxBytes);
            case ObjectMessage object -> opaque(object, JmsExtension.OBJECT, OBJECT_CONTENT_TYPE, maxBytes);
            case MapMessage map -> opaque(map, JmsExtension.MAP, "application/octet-stream", maxBytes);
            case StreamMessage stream -> opaque(stream, JmsExtension.STREAM, "application/octet-stream", maxBytes);
            default -> new Read(MessageBody.empty(), JmsExtension.GENERIC, false, null);
        };
    }

    private static Read text(TextMessage message, long maxBytes) throws JMSException {
        String text = message.getText();
        byte[] all = text == null ? new byte[0] : text.getBytes(StandardCharsets.UTF_8);
        return cut(all, JmsExtension.TEXT, maxBytes, null);
    }

    private static Read bytes(BytesMessage message, long maxBytes) throws JMSException {
        long length = message.getBodyLength();
        int take = (int) Math.min(length, Math.max(0, maxBytes));
        ByteArrayOutputStream out = new ByteArrayOutputStream(take);
        byte[] chunk = new byte[(int) Math.min(8192, Math.max(1, take))];
        while (out.size() < take) {
            int n = message.readBytes(chunk, Math.min(chunk.length, take - out.size()));
            if (n <= 0) {
                break;
            }
            out.write(chunk, 0, n);
        }
        return new Read(MessageBody.of(out.toByteArray()), JmsExtension.BYTES, length > take, null);
    }

    private static Read opaque(Message message, int type, String contentType, long maxBytes)
            throws JMSException, IOException {
        if (!(message instanceof ActiveMQMessage active)) {
            return new Read(MessageBody.empty(), type, false, contentType);
        }
        ByteSequence content = active.getContent();
        if (content == null || content.getLength() == 0) {
            return new Read(MessageBody.empty(), type, false, contentType);
        }
        InputStream raw = new ByteArrayInputStream(content.getData(), content.getOffset(), content.getLength());
        InputStream in = active.isCompressed() ? new InflaterInputStream(raw) : raw;
        try (in) {
            // One byte more than the cap tells whether the body was cut.
            int limit = (int) Math.min(Integer.MAX_VALUE - 8L, Math.max(0, Math.min(maxBytes, Integer.MAX_VALUE)) + 1L);
            byte[] bytes = in.readNBytes(limit);
            return cut(bytes, type, maxBytes, contentType);
        }
    }

    private static Read cut(byte[] bytes, int type, long maxBytes, @Nullable String contentType) {
        boolean truncated = bytes.length > maxBytes;
        byte[] kept = truncated ? Arrays.copyOf(bytes, (int) Math.max(0, maxBytes)) : bytes;
        return new Read(MessageBody.of(kept), type, truncated, contentType);
    }

    /**
     * A JMS message holding {@code body}.
     *
     * @param type the JMS type of the message it was read as, when it is known
     * @param ceiling the most bytes of a streamed body that is read into memory
     */
    public static Message write(Session session, MessageBody body, Optional<Integer> type, long ceiling)
            throws JMSException {
        int jmsType = type.orElse(-1);
        if (jmsType == JmsExtension.OBJECT || jmsType == JmsExtension.MAP || jmsType == JmsExtension.STREAM) {
            throw Refusals.invalid("ActiveMQ Classic messages of JMS type " + jmsType
                    + " (object, map and stream) are read as opaque bytes and cannot be sent.");
        }
        byte[] bytes = bytes(body, ceiling);
        if (jmsType == JmsExtension.BYTES) {
            return bytesMessage(session, bytes);
        }
        Optional<String> text = utf8(bytes);
        if (jmsType == JmsExtension.TEXT) {
            return textMessage(
                    session,
                    text.orElseThrow(() ->
                            Refusals.invalid("The body is not valid UTF-8, so it cannot be sent as a text message.")));
        }
        // With no type to keep, a body that is text is sent as text, as a JMS client expects.
        return text.isPresent() ? textMessage(session, text.get()) : bytesMessage(session, bytes);
    }

    private static Message textMessage(Session session, String text) throws JMSException {
        return session.createTextMessage(text);
    }

    private static Message bytesMessage(Session session, byte[] bytes) throws JMSException {
        BytesMessage message = session.createBytesMessage();
        message.writeBytes(bytes);
        return message;
    }

    private static byte[] bytes(MessageBody body, long ceiling) {
        if (body.size() > ceiling) {
            throw Refusals.invalid("The body is larger than the " + ceiling + " bytes the driver holds in memory.");
        }
        Optional<Blob> held = body.bytes();
        if (held.isPresent()) {
            return held.get().toByteArray();
        }
        try (InputStream in = body.openStream()) {
            return in.readNBytes((int) Math.min(Integer.MAX_VALUE - 8L, ceiling));
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static Optional<String> utf8(byte[] bytes) {
        try {
            return Optional.of(StandardCharsets.UTF_8
                    .newDecoder()
                    .onMalformedInput(CodingErrorAction.REPORT)
                    .onUnmappableCharacter(CodingErrorAction.REPORT)
                    .decode(ByteBuffer.wrap(bytes))
                    .toString());
        } catch (CharacterCodingException e) {
            return Optional.empty();
        }
    }
}
