package io.github.sudoitir.openbroker.activemq.internal.openwire;

import jakarta.jms.JMSException;
import org.apache.activemq.ActiveMQMessageConsumer;
import org.apache.activemq.ActiveMQSession;
import org.apache.activemq.command.ActiveMQMessage;
import org.apache.activemq.command.MessageAck;

/**
 * A poison acknowledgement: the consumer tells the broker that a message cannot be processed, so the broker's own
 * dead-letter strategy takes it (the shared {@code ActiveMQ.DLQ} by default). The client sends one itself when a
 * message has been redelivered past its policy, but offers no method to send one on demand, so the driver builds the
 * acknowledgement the client would.
 */
public final class PoisonAck {

    private PoisonAck() {}

    /** Poison-acknowledges {@code message}, which {@code consumer} received on {@code session}. */
    public static void send(
            ActiveMQSession session, ActiveMQMessageConsumer consumer, ActiveMQMessage message, String reason)
            throws JMSException {
        MessageAck ack = new MessageAck();
        ack.setAckType(MessageAck.POISON_ACK_TYPE);
        ack.setConsumerId(consumer.getConsumerId());
        ack.setDestination(message.getDestination());
        ack.setFirstMessageId(message.getMessageId());
        ack.setLastMessageId(message.getMessageId());
        ack.setMessageCount(1);
        ack.setPoisonCause(new Throwable(reason));
        session.syncSendPacket(ack);
    }
}
