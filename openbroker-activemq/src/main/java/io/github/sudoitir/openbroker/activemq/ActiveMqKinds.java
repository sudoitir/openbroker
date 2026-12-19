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
    /** Whether the broker slows a queue's producers when the queue's memory fills; absent when the broker does not say. */
    public static final String PRODUCER_FLOW_CONTROL = "activemq.producer_flow_control";
    /** The memory, in bytes, a queue holds undelivered messages in before paging them out; absent when not read. */
    public static final String MEMORY_LIMIT_BYTES = "activemq.memory_limit_bytes";
    /** How many messages the broker pages in for one browse of a queue; absent when not read. */
    public static final String MAX_BROWSE_PAGE_SIZE = "activemq.max_browse_page_size";
    /** The address a client connected from. */
    public static final String REMOTE_ADDRESS = "activemq.remote_address";

    private ActiveMqKinds() {}
}
