package io.github.sudoitir.openbroker.activemq.internal.openwire;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.sudoitir.openbroker.BrokerException;
import io.github.sudoitir.openbroker.NodeId;
import io.github.sudoitir.openbroker.Status;
import io.github.sudoitir.openbroker.activemq.ActiveMqKinds;
import io.github.sudoitir.openbroker.messaging.Blob;
import io.github.sudoitir.openbroker.messaging.JmsExtension;
import io.github.sudoitir.openbroker.messaging.Message;
import io.github.sudoitir.openbroker.messaging.MessageBody;
import io.github.sudoitir.openbroker.messaging.MessageHeaders;
import io.github.sudoitir.openbroker.messaging.MessagePart;
import io.github.sudoitir.openbroker.messaging.OutboundMessage;
import io.github.sudoitir.openbroker.messaging.PropertyValue;
import io.github.sudoitir.openbroker.model.Attributes;
import io.github.sudoitir.openbroker.model.ResourceId;
import io.github.sudoitir.openbroker.model.ResourcePath;
import jakarta.jms.BytesMessage;
import jakarta.jms.Session;
import jakarta.jms.TextMessage;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Map;
import java.util.zip.DeflaterOutputStream;
import org.apache.activemq.command.ActiveMQBytesMessage;
import org.apache.activemq.command.ActiveMQMapMessage;
import org.apache.activemq.command.ActiveMQObjectMessage;
import org.apache.activemq.command.ActiveMQTextMessage;
import org.apache.activemq.util.ByteSequence;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

/** The mapping between JMS messages and the SDK's, with the messages built in memory: no broker. */
class BodiesTest {

    private static final ResourceId QUEUE = new ResourceId(ActiveMqKinds.QUEUE, ResourcePath.of("q"));
    private static final NodeId NODE = NodeId.of("n1");
    private static final Clock CLOCK = Clock.fixed(Instant.parse("2026-12-16T10:00:00Z"), ZoneOffset.UTC);

    private static Session session() throws Exception {
        Session session = Mockito.mock(Session.class);
        Mockito.when(session.createTextMessage(Mockito.anyString())).thenAnswer(call -> {
            ActiveMQTextMessage text = new ActiveMQTextMessage();
            text.setText(call.getArgument(0));
            return text;
        });
        Mockito.when(session.createBytesMessage()).thenAnswer(call -> new ActiveMQBytesMessage());
        return session;
    }

    private static Message read(jakarta.jms.Message message, long max) throws Exception {
        return MessageCodec.read(message, QUEUE, NODE, max);
    }

    @Test
    void aTextMessageIsItsTextAsUtf8() throws Exception {
        ActiveMQTextMessage text = new ActiveMQTextMessage();
        text.setText("h\u00e9llo");
        Message read = read(text, 1000);
        assertThat(read.body().bytes()).contains(Blob.utf8("h\u00e9llo"));
        assertThat(JmsExtension.messageType(read)).contains(JmsExtension.TEXT);
    }

    @Test
    void aBytesMessageIsItsBytesVerbatim() throws Exception {
        ActiveMQBytesMessage bytes = new ActiveMQBytesMessage();
        byte[] payload = new byte[20000];
        for (int i = 0; i < payload.length; i++) {
            payload[i] = (byte) i;
        }
        bytes.writeBytes(payload);
        bytes.reset();
        Message read = read(bytes, Long.MAX_VALUE);
        assertThat(read.body().bytes().orElseThrow().toByteArray()).isEqualTo(payload);
        assertThat(JmsExtension.messageType(read)).contains(JmsExtension.BYTES);
    }

    @Test
    void aBodyLongerThanTheCapIsCutAndSaysSo() throws Exception {
        ActiveMQTextMessage text = new ActiveMQTextMessage();
        text.setText("0123456789");
        Message read = read(text, 4);
        assertThat(read.body().bytes().orElseThrow().asUtf8()).isEqualTo("0123");
        assertThat(read.truncated()).containsExactly(MessagePart.BODY);
    }

    /** The message type a client would deserialize: reading must never reach {@code getObject()}. */
    @Test
    void anObjectMessageIsOpaqueBytesAndIsNeverDeserialized() throws Exception {
        ActiveMQObjectMessage object = new ActiveMQObjectMessage() {
            @Override
            public java.io.Serializable getObject() {
                throw new AssertionError("getObject() must never be called");
            }
        };
        object.setObject("secret-class-data");
        object.storeContent();
        Message read = read(object, Long.MAX_VALUE);
        assertThat(read.body().size()).isPositive();
        assertThat(read.headers().contentType()).contains(Bodies.OBJECT_CONTENT_TYPE);
        assertThat(JmsExtension.messageType(read)).contains(JmsExtension.OBJECT);
    }

    @Test
    void aCompressedObjectBodyIsInflatedAndBoundedByTheCap() throws Exception {
        byte[] plain = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".getBytes(StandardCharsets.UTF_8);
        ByteArrayOutputStream packed = new ByteArrayOutputStream();
        try (DeflaterOutputStream deflate = new DeflaterOutputStream(packed)) {
            deflate.write(plain);
        }
        ActiveMQObjectMessage object = new ActiveMQObjectMessage();
        object.setContent(new ByteSequence(packed.toByteArray()));
        object.setCompressed(true);
        assertThat(read(object, Long.MAX_VALUE).body().bytes().orElseThrow().toByteArray())
                .isEqualTo(plain);
        Message cut = read(object, 8);
        assertThat(cut.body().size()).isEqualTo(8);
        assertThat(cut.truncated()).containsExactly(MessagePart.BODY);
    }

    @Test
    void aMapMessageIsOpaqueBytesWithItsType() throws Exception {
        ActiveMQMapMessage map = new ActiveMQMapMessage();
        map.setString("k", "v");
        map.storeContent();
        Message read = read(map, Long.MAX_VALUE);
        assertThat(JmsExtension.messageType(read)).contains(JmsExtension.MAP);
        assertThat(read.body().size()).isPositive();
    }

    private static OutboundMessage object() {
        return new OutboundMessage(
                MessageHeaders.empty(),
                Map.of(),
                MessageBody.of(new byte[] {1, 2}),
                Map.of(
                        JmsExtension.NAMESPACE,
                        Attributes.builder()
                                .putRaw(JmsExtension.MESSAGE_TYPE, JmsExtension.OBJECT)
                                .build()));
    }

    @Test
    void sendingAnObjectMessageIsRefused() throws Exception {
        assertThatThrownBy(() -> MessageCodec.write(session(), object(), CLOCK, 1000))
                .isInstanceOfSatisfying(
                        BrokerException.class, e -> assertThat(e.status()).isEqualTo(Status.INVALID_ARGUMENT));
    }

    @Test
    void textIsSentAsTextAndOtherBytesAsBytes() throws Exception {
        {
            Session session = session();
            jakarta.jms.Message text = MessageCodec.write(
                            session, OutboundMessage.of(MessageBody.of(Blob.utf8("hi"))), CLOCK, 1000)
                    .message();
            assertThat(text).isInstanceOf(TextMessage.class);
            jakarta.jms.Message bytes = MessageCodec.write(
                            session, OutboundMessage.of(MessageBody.of(new byte[] {(byte) 0xff, 0})), CLOCK, 1000)
                    .message();
            assertThat(bytes).isInstanceOf(BytesMessage.class);
        }
    }

    @Test
    void aMessageReadAsBytesIsSentAsBytesEvenWhenItsBytesAreText() throws Exception {
        OutboundMessage message = new OutboundMessage(
                MessageHeaders.empty(),
                Map.of(),
                MessageBody.of(Blob.utf8("plain")),
                Map.of(
                        JmsExtension.NAMESPACE,
                        Attributes.builder()
                                .putRaw(JmsExtension.MESSAGE_TYPE, JmsExtension.BYTES)
                                .build()));
        {
            Session session = session();
            assertThat(MessageCodec.write(session, message, CLOCK, 1000).message())
                    .isInstanceOf(BytesMessage.class);
        }
    }

    @Test
    void headersAndPropertiesSurviveASendAndARead() throws Exception {
        OutboundMessage message = new OutboundMessage(
                MessageHeaders.builder()
                        .correlationId("c-1")
                        .type("order")
                        .groupId("g-1")
                        .priority(7)
                        .contentType("application/json")
                        .durable(false)
                        .expiresAt(CLOCK.instant().plusSeconds(60))
                        .build(),
                Map.of("n", PropertyValue.of(5), "s", PropertyValue.of("x"), "b", PropertyValue.of(true)),
                MessageBody.of(Blob.utf8("{}")),
                Map.of());
        {
            Session session = session();
            MessageCodec.Outgoing out = MessageCodec.write(session, message, CLOCK, 1000);
            assertThat(out.priority()).isEqualTo(7);
            assertThat(out.deliveryMode()).isEqualTo(jakarta.jms.DeliveryMode.NON_PERSISTENT);
            assertThat(out.timeToLive()).isEqualTo(60_000);
            Message read = read(out.message(), 1000);
            assertThat(read.headers().correlationId()).contains("c-1");
            assertThat(read.headers().type()).contains("order");
            assertThat(read.headers().groupId()).contains("g-1");
            assertThat(read.headers().contentType()).contains("application/json");
            assertThat(read.properties())
                    .containsOnlyKeys("n", "s", "b")
                    .containsEntry("n", PropertyValue.of(5))
                    .containsEntry("s", PropertyValue.of("x"))
                    .containsEntry("b", PropertyValue.of(true));
        }
    }

    @Test
    void whatAJmsMessageCannotCarryIsRefusedNotDropped() throws Exception {
        {
            Session session = session();
            for (OutboundMessage message : new OutboundMessage[] {
                new OutboundMessage(
                        MessageHeaders.builder().deduplicationId("d").build(), Map.of(), MessageBody.empty(), Map.of()),
                new OutboundMessage(
                        MessageHeaders.builder().key(Blob.utf8("k")).build(), Map.of(), MessageBody.empty(), Map.of()),
                new OutboundMessage(
                        MessageHeaders.empty(),
                        Map.of("JMSXThing", PropertyValue.of(1)),
                        MessageBody.empty(),
                        Map.of()),
                new OutboundMessage(
                        MessageHeaders.empty(),
                        Map.of("p", new PropertyValue.OfBytes(Blob.utf8("b"))),
                        MessageBody.empty(),
                        Map.of())
            }) {
                assertThatThrownBy(() -> MessageCodec.write(session, message, CLOCK, 1000))
                        .isInstanceOf(BrokerException.class);
            }
            assertThatThrownBy(() -> MessageCodec.write(
                            session,
                            new OutboundMessage(
                                    MessageHeaders.builder()
                                            .deliverAt(CLOCK.instant().plusSeconds(5))
                                            .build(),
                                    Map.of(),
                                    MessageBody.empty(),
                                    Map.of()),
                            CLOCK,
                            1000))
                    .isInstanceOfSatisfying(
                            BrokerException.class, e -> assertThat(e.status()).isEqualTo(Status.UNIMPLEMENTED));
        }
    }

    @Test
    void aReplyToWithAnOptionOrWildcardIsRefused() throws Exception {
        {
            Session session = session();
            for (String replyTo : new String[] {"queue://a?consumer.priority=1", "queue://a,b", "queue://a.>"}) {
                OutboundMessage message = new OutboundMessage(
                        MessageHeaders.builder().replyTo(replyTo).build(), Map.of(), MessageBody.empty(), Map.of());
                assertThatThrownBy(() -> MessageCodec.write(session, message, CLOCK, 1000))
                        .isInstanceOf(BrokerException.class);
            }
        }
    }

    @Test
    void aStreamedBodyOverTheCeilingIsRefused() {
        MessageBody streamed = MessageBody.streamed(5000, () -> new ByteArrayInputStream(new byte[5000]));
        assertThatThrownBy(() -> {
                    {
                        Session session = session();
                        MessageCodec.write(session, OutboundMessage.of(streamed), CLOCK, 1000);
                    }
                })
                .isInstanceOf(BrokerException.class);
    }
}
