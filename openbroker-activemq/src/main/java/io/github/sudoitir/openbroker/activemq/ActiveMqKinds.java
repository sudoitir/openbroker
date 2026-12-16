package io.github.sudoitir.openbroker.activemq;

import io.github.sudoitir.openbroker.model.KindId;

/** The kinds the ActiveMQ Classic driver defines, and its native attribute keys. */
public final class ActiveMqKinds {

    /** A queue: a subscription of its own, which messages are sent to and received from. */
    public static final KindId QUEUE = KindId.of("activemq.queue");
    /** A topic: a destination, publish-subscribe. */
    public static final KindId TOPIC = KindId.of("activemq.topic");
    /** A durable subscription: a subscription under a topic, kept while its client is away. */
    public static final KindId DURABLE_SUBSCRIPTION = KindId.of("activemq.durable-subscription");

    public static final KindId CONNECTION = KindId.of("activemq.connection");
    public static final KindId CONSUMER = KindId.of("activemq.consumer");
    public static final KindId PRODUCER = KindId.of("activemq.producer");

    // Native attribute keys.

    /** The client id of a connection or of a durable subscription's owner. */
    public static final String CLIENT_ID = "activemq.client_id";
    /** The name a durable subscription was created with. */
    public static final String SUBSCRIPTION_NAME = "activemq.subscription_name";
    /** Whether the broker treats a queue as a dead-letter queue. */
    public static final String DEAD_LETTER = "activemq.dead_letter";
    /** The address a client connected from. */
    public static final String REMOTE_ADDRESS = "activemq.remote_address";

    private ActiveMqKinds() {}
}
