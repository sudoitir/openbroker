package io.github.sudoitir.openbroker.activemq.internal.admin;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.sudoitir.openbroker.NodeId;
import io.github.sudoitir.openbroker.activemq.ActiveMqKinds;
import io.github.sudoitir.openbroker.model.AttributeKey;
import io.github.sudoitir.openbroker.model.KindId;
import io.github.sudoitir.openbroker.model.MetricKeys;
import io.github.sudoitir.openbroker.model.MetricValue;
import io.github.sudoitir.openbroker.model.Resource;
import io.github.sudoitir.openbroker.model.ResourceId;
import io.github.sudoitir.openbroker.model.RouteClass;
import io.github.sudoitir.openbroker.model.RouteEndpoint;
import io.github.sudoitir.openbroker.model.StandardAttributes;
import java.net.URI;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/** The row shapes are the answers a 6.4.0 broker gave when it was probed. */
class ListRowsTest {

    private static final JsonMapper JSON = JsonMapper.builder().build();
    private static final NodeId NODE = NodeId.of("node-1");
    private static final Instant NOW = Instant.parse("2026-12-16T12:00:00Z");
    private static final String B = "org.apache.activemq:type=Broker,brokerName=localhost";

    private static JsonNode json(String text) {
        return JSON.readTree(text);
    }

    private static List<Resource> parse(String kind, Map<String, JsonNode> mbeans) {
        return ListRows.parse(KindId.of(kind), mbeans, NODE, NOW);
    }

    private static long metric(Resource r, AttributeKey<MetricValue> key) {
        return r.attributes().get(key).orElseThrow().asLong();
    }

    @Test
    void aQueueReportsItsPolicyFactsAndLeavesOutWhatTheBrokerDidNotSay() {
        String name = B + ",destinationType=Queue,destinationName=q1";
        Resource read = parse("activemq.queue", Map.of(name, json("""
                                {"Name":"q1","ProducerFlowControl":true,"MemoryLimit":1048576,"MaxBrowsePageSize":400}\
                                """))).getFirst();
        assertThat(read.attributes().raw(ActiveMqKinds.PRODUCER_FLOW_CONTROL)).contains(true);
        assertThat(read.attributes().raw(ActiveMqKinds.MEMORY_LIMIT_BYTES)).contains(1048576L);
        assertThat(read.attributes().raw(ActiveMqKinds.MAX_BROWSE_PAGE_SIZE)).contains(400L);

        Resource silent = parse("activemq.queue", Map.of(name, json("{\"Name\":\"q1\",\"MemoryLimit\":null}")))
                .getFirst();
        assertThat(silent.attributes().raw(ActiveMqKinds.PRODUCER_FLOW_CONTROL)).isEmpty();
        assertThat(silent.attributes().raw(ActiveMqKinds.MEMORY_LIMIT_BYTES)).isEmpty();
        assertThat(silent.attributes().raw(ActiveMqKinds.MAX_BROWSE_PAGE_SIZE)).isEmpty();
    }

    @Test
    void aBridgeIsALinkRouteNamedByItsConnectorAndTheRemoteBrokerAndSaysWhatTheBrokerDidNotReport() {
        String name = B + ",connector=duplexNetworkConnectors,networkConnectorName=a-to-b,networkBridge=\"b\"";
        JsonNode attributes = json("""
                {"RemoteBrokerName":"broker-b","RemoteAddress":"localhost/127.0.0.1:61616","LocalBrokerName":"broker-a",\
                "CreatedByDuplex":true,"EnqueueCounter":12}\
                """);

        Resource bridge =
                parse("activemq.network-bridge", Map.of(name, attributes)).getFirst();

        assertThat(bridge.id()).isEqualTo(ResourceId.of("activemq.network-bridge", "a-to-b", "broker-b"));
        assertThat(bridge.attributes().get(StandardAttributes.ROUTE_CLASS)).contains(RouteClass.LINK);
        assertThat(bridge.attributes().get(StandardAttributes.ROUTE_SOURCE)).isEmpty();
        assertThat(bridge.attributes().get(StandardAttributes.ROUTE_TARGET))
                .contains(new RouteEndpoint.Remote(URI.create("tcp://127.0.0.1:61616"), "broker-b"));
        assertThat(bridge.attributes().raw(ActiveMqKinds.NETWORK_CONNECTOR)).contains("a-to-b");
        assertThat(bridge.attributes().raw(ActiveMqKinds.DUPLEX)).contains(true);
        assertThat(metric(bridge, MetricKeys.ENQUEUED)).isEqualTo(12);
        assertThat(bridge.attributes().get(MetricKeys.ACKNOWLEDGED)).isEmpty();
        assertThat(parse("activemq.network-bridge", Map.of(name, json("{\"RemoteAddress\":\"tcp://x:1\"}"))))
                .isEmpty();
    }

    @Test
    void twoConnectorsToOneBrokerAreTwoBridges() {
        JsonNode attributes = json("{\"RemoteBrokerName\":\"broker-b\",\"RemoteAddress\":\"tcp://b:61616\"}");
        Map<String, JsonNode> mbeans = new LinkedHashMap<>();
        mbeans.put(B + ",connector=networkConnectors,networkConnectorName=queues,networkBridge=\"b1\"", attributes);
        mbeans.put(B + ",connector=networkConnectors,networkConnectorName=topics,networkBridge=\"b2\"", attributes);

        List<Resource> bridges = parse("activemq.network-bridge", mbeans);

        assertThat(bridges)
                .extracting(Resource::id)
                .containsExactlyInAnyOrder(
                        ResourceId.of("activemq.network-bridge", "queues", "broker-b"),
                        ResourceId.of("activemq.network-bridge", "topics", "broker-b"));
    }

    @Test
    void aQueueIsADeadLetterQueueWhenTheBrokerSaysSoOrItsNameDoes() {
        Map<String, JsonNode> mbeans = new LinkedHashMap<>();
        for (String name : List.of("ActiveMQ.DLQ", "ActiveMQ.DLQ.Queue.orders", "ActiveMQ.DLQX", "rd.compat.dlqtest")) {
            mbeans.put(
                    B + ",destinationType=Queue,destinationName=" + name,
                    json("{\"Name\":\"" + name + "\",\"DLQ\":false}"));
        }
        mbeans.put(B + ",destinationType=Queue,destinationName=custom", json("{\"Name\":\"custom\",\"DLQ\":true}"));

        List<Resource> rows = parse("activemq.queue", mbeans);

        assertThat(rows)
                .extracting(r -> r.id().name() + "="
                        + r.attributes().raw(ActiveMqKinds.DEAD_LETTER).orElseThrow())
                .containsExactly(
                        "ActiveMQ.DLQ=true",
                        "ActiveMQ.DLQ.Queue.orders=true",
                        "ActiveMQ.DLQX=false",
                        "rd.compat.dlqtest=false",
                        "custom=true");
    }

    @Test
    void aQueueIsDurablePointToPointWithItsCounters() {
        JsonNode attributes = json("""
                {"Name":"q1","QueueSize":3,"EnqueueCount":31,"DequeueCount":28,"ConsumerCount":1,"ProducerCount":2,\
                "InFlightCount":1,"ExpiredCount":4,"DLQ":false,"Paused":false}\
                """);

        List<Resource> rows =
                parse("activemq.queue", Map.of(B + ",destinationType=Queue,destinationName=q1", attributes));

        assertThat(rows).hasSize(1);
        Resource q = rows.getFirst();
        assertThat(q.id()).isEqualTo(ResourceId.of("activemq.queue", "q1"));
        assertThat(metric(q, MetricKeys.BACKLOG)).isEqualTo(3);
        assertThat(metric(q, MetricKeys.ENQUEUED)).isEqualTo(31);
        assertThat(metric(q, MetricKeys.ACKNOWLEDGED)).isEqualTo(28);
        assertThat(metric(q, MetricKeys.EXPIRED)).isEqualTo(4);
        assertThat(q.attributes().get(StandardAttributes.DURABLE)).contains(true);
        assertThat(q.attributes().raw(ActiveMqKinds.DEAD_LETTER)).contains(false);
        assertThat(q.placements()).hasSize(1);
        assertThat(q.observedAt()).isEqualTo(NOW);
    }

    @Test
    void aQueueNamedWithAColonKeepsItsRealNameNotTheEncodedOne() {
        JsonNode attributes = json("{\"Name\":\"a:b\",\"QueueSize\":0}");

        List<Resource> rows =
                parse("activemq.queue", Map.of(B + ",destinationType=Queue,destinationName=a_b", attributes));

        assertThat(rows.getFirst().id().name()).isEqualTo("a:b");
    }

    @Test
    void advisoryDestinationsAreTheBrokersOwnAndAreNotListed() {
        JsonNode advisory = json("{\"Name\":\"ActiveMQ.Advisory.Queue\",\"ConsumerCount\":0}");
        JsonNode mine = json("{\"Name\":\"t1\",\"ConsumerCount\":1}");
        Map<String, JsonNode> mbeans = new LinkedHashMap<>();
        mbeans.put(B + ",destinationType=Topic,destinationName=ActiveMQ.Advisory.Queue", advisory);
        mbeans.put(B + ",destinationType=Topic,destinationName=t1", mine);

        List<Resource> rows = parse("activemq.topic", mbeans);

        assertThat(rows).extracting(r -> r.id().name()).containsExactly("t1");
    }

    @Test
    void aDurableSubscriptionIsNamedByTopicClientAndSubscription() {
        JsonNode attributes = json("""
                {"Active":false,"DispatchedQueueSize":0,"DestinationName":"t1","PendingQueueSize":5,"ClientId":"c1",\
                "SubscriptionName":"consumer-1","DequeueCounter":0,"EnqueueCounter":5,"Selector":"a = 1"}\
                """);

        List<Resource> rows = parse(
                "activemq.durable-subscription",
                Map.of(
                        B
                                + ",destinationType=Topic,destinationName=t1,endpoint=Consumer,clientId=c1,consumerId=Durable(c1_consumer-1)",
                        attributes));

        Resource s = rows.getFirst();
        assertThat(s.id()).isEqualTo(ResourceId.of("activemq.durable-subscription", "t1", "c1", "consumer-1"));
        assertThat(s.attributes().get(StandardAttributes.PARENT)).contains(ResourceId.of("activemq.topic", "t1"));
        assertThat(s.attributes().get(StandardAttributes.FILTER)).contains("a = 1");
        assertThat(metric(s, MetricKeys.BACKLOG)).isEqualTo(5);
    }

    @Test
    void aConnectionRegisteredUnderTwoViewsIsListedOnceByItsClientId() {
        JsonNode byClient = json("""
                {"ConnectionId":"ID:x:1","ClientId":"c1","RemoteAddress":"tcp://127.0.0.1:33428","UserName":"admin",\
                "ConnectedTimestamp":1797442477241,"Consumers":[{"objectName":"a"},{"objectName":"b"}],"Producers":[],"Blocked":false,"Slow":false}\
                """);
        JsonNode byAddress =
                json("{\"ConnectionId\":\"ID:x:1\",\"ClientId\":\"c1\",\"RemoteAddress\":\"tcp://127.0.0.1:33428\"}");
        Map<String, JsonNode> mbeans = new LinkedHashMap<>();
        String prefix = B + ",connector=clientConnectors,connectorName=openwire";
        mbeans.put(prefix + ",connectionViewType=remoteAddress,connectionName=tcp_//127.0.0.1_33428", byAddress);
        mbeans.put(prefix + ",connectionViewType=clientId,connectionName=c1", byClient);

        List<Resource> rows = parse("activemq.connection", mbeans);

        assertThat(rows).hasSize(1);
        Resource c = rows.getFirst();
        assertThat(c.id()).isEqualTo(ResourceId.of("activemq.connection", "c1"));
        assertThat(c.attributes().get(StandardAttributes.PRINCIPAL)).contains("admin");
        assertThat(c.attributes().get(StandardAttributes.PROTOCOL)).contains("openwire");
        assertThat(metric(c, MetricKeys.CONSUMER_COUNT)).isEqualTo(2);
        assertThat(c.attributes().get(StandardAttributes.CREATED_AT)).contains(Instant.ofEpochMilli(1797442477241L));
    }

    @Test
    void aConnectionWithNoClientIdIsListedByItsRemoteAddressView() {
        JsonNode byAddress = json("{\"ConnectionId\":\"ID:y:1\",\"RemoteAddress\":\"tcp://127.0.0.1:33790\"}");
        String prefix = B + ",connector=clientConnectors,connectorName=openwire";

        List<Resource> rows = parse(
                "activemq.connection",
                Map.of(prefix + ",connectionViewType=remoteAddress,connectionName=tcp_//127.0.0.1_33790", byAddress));

        assertThat(rows.getFirst().id().name()).isEqualTo("tcp_//127.0.0.1_33790");
    }

    @Test
    void aConsumerHangsOffItsConnectionAndNamesItsDestination() {
        JsonNode attributes = json("""
                {"DestinationName":"q2","DestinationQueue":true,"DestinationTopic":false,"Selector":null,"UserName":null,\
                "Durable":false,"SubscriptionName":null,"DispatchedQueueSize":2,"DispatchedCounter":9,"DequeueCounter":7,\
                "Connection":{"objectName":"org.apache.activemq:brokerName=localhost,connectionName=cid,connectionViewType=clientId,connector=clientConnectors,connectorName=openwire,type=Broker"}}\
                """);

        List<Resource> rows = parse(
                "activemq.consumer",
                Map.of(
                        B
                                + ",destinationType=Queue,destinationName=q2,endpoint=Consumer,clientId=cid,consumerId=ID_h-1_1_1_1",
                        attributes));

        Resource c = rows.getFirst();
        assertThat(c.id()).isEqualTo(ResourceId.of("activemq.consumer", "cid", "ID_h-1_1_1_1"));
        assertThat(c.attributes().get(StandardAttributes.PARENT)).contains(ResourceId.of("activemq.connection", "cid"));
        assertThat(c.attributes().get(StandardAttributes.DESTINATION)).contains(ResourceId.of("activemq.queue", "q2"));
        assertThat(c.attributes().get(StandardAttributes.SUBSCRIPTION)).contains(ResourceId.of("activemq.queue", "q2"));
        assertThat(metric(c, MetricKeys.IN_FLIGHT)).isEqualTo(2);
    }

    @Test
    void anAdvisoryConsumerIsNotListed() {
        JsonNode attributes = json("{\"DestinationName\":\"ActiveMQ.Advisory.TempQueue\",\"DestinationTopic\":true}");

        List<Resource> rows = parse(
                "activemq.consumer",
                Map.of(
                        B
                                + ",destinationType=Topic,destinationName=ActiveMQ.Advisory.TempQueue,endpoint=Consumer,clientId=c1,consumerId=x",
                        attributes));

        assertThat(rows).isEmpty();
    }

    @Test
    void aProducerNamesItsDestination() {
        JsonNode attributes = json("{\"DestinationName\":\"t1\",\"DestinationTopic\":true}");

        List<Resource> rows = parse(
                "activemq.producer",
                Map.of(
                        B + ",destinationType=Topic,destinationName=t1,endpoint=Producer,clientId=c1,producerId=p1",
                        attributes));

        assertThat(rows.getFirst().id()).isEqualTo(ResourceId.of("activemq.producer", "c1", "p1"));
        assertThat(rows.getFirst().attributes().get(StandardAttributes.DESTINATION))
                .contains(ResourceId.of("activemq.topic", "t1"));
    }

    @Test
    void anOfflineDurableSubscriptionIsASubscriptionAndNotAConsumer() {
        JsonNode attributes = json("""
                {"Active":false,"DispatchedQueueSize":0,"DestinationName":"t1","PendingQueueSize":0,"ClientId":"c1",\
                "Durable":false,"SubscriptionName":"consumer-1","DequeueCounter":0,"EnqueueCounter":0,"Selector":null}\
                """);
        String name = B
                + ",destinationType=Topic,destinationName=t1,endpoint=Consumer,clientId=c1,consumerId=Durable(c1_consumer-1)";

        assertThat(parse("activemq.consumer", Map.of(name, attributes))).isEmpty();
        assertThat(parse("activemq.durable-subscription", Map.of(name, attributes)))
                .hasSize(1);
    }
}
