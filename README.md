# OpenBroker

JDBC-style drivers for message brokers: one Java API, and one vocabulary, to inspect, operate and move messages on Apache Kafka, RabbitMQ, Apache ActiveMQ Artemis and Apache ActiveMQ Classic.

[![Maven Central](https://img.shields.io/maven-central/v/io.github.sudoitir/openbroker-api)](https://central.sonatype.com/artifact/io.github.sudoitir/openbroker-api)
[![CI](https://github.com/sudoitir/openbroker/actions/workflows/ci.yml/badge.svg)](https://github.com/sudoitir/openbroker/actions/workflows/ci.yml)
[![License](https://img.shields.io/badge/license-Apache--2.0-blue)](LICENSE)
[![Javadoc](https://javadoc.io/badge2/io.github.sudoitir/openbroker-api/javadoc.svg)](https://javadoc.io/doc/io.github.sudoitir/openbroker-api)
[![Ask DeepWiki](https://img.shields.io/badge/Ask-DeepWiki-blue)](https://deepwiki.com/sudoitir/openbroker)

- **One API, drivers found by `ServiceLoader`.** You program against `openbroker-api`, which depends on JSpecify only; a driver on the class path plugs in like a JDBC driver, and a conformance kit (the TCK) proves each one against a real broker.
- **Operations are previewed first.** A preview states the change, an estimate and an etag; `execute(…, Precondition.ifMatch(etag))` refuses if the resource changed in between.
- **Results are honest.** A cluster-wide call returns a `Partial` naming each node's outcome. An error is a `BrokerException` with a status, a reason, and whether the request was sent.

## Supported systems

| System | Driver artifact | Supported versions | Tested by the TCK in CI |
| --- | --- | --- | --- |
| Apache Kafka | `openbroker-kafka` | 2.1 and later | 2.1, 3.0, 3.9, 4.0 and 4.4 (2.8 is covered by an integration test in CI, not by the TCK) |
| RabbitMQ | `openbroker-rabbitmq` | 3.13 and later | 3.13, 4.2 and 4.4 |
| Apache ActiveMQ Artemis | `openbroker-artemis` | 2.33 and later | 2.33 and 2.57 |
| Apache ActiveMQ Classic | `openbroker-activemq` | 5.18 and later | 5.18 and 6.4 |

Status: pre-1.0 (`0.x`). The API may change between minor versions until 1.0.

## Quick start

Use the version the Maven Central badge shows; `0.16.0` below was the latest at the time of writing.

```xml
<dependencyManagement>
  <dependencies>
    <dependency>
      <groupId>io.github.sudoitir</groupId>
      <artifactId>openbroker-bom</artifactId>
      <version>0.16.0</version>
      <type>pom</type>
      <scope>import</scope>
    </dependency>
  </dependencies>
</dependencyManagement>
<dependencies>
  <dependency>
    <groupId>io.github.sudoitir</groupId>
    <artifactId>openbroker-api</artifactId>
  </dependency>
  <dependency>
    <groupId>io.github.sudoitir</groupId>
    <artifactId>openbroker-artemis</artifactId>
    <scope>runtime</scope>
  </dependency>
</dependencies>
```

```java
try (BrokerDrivers drivers = BrokerDrivers.load();
        ClusterConnection cluster = drivers.connect(new ConnectRequest(
                "artemis",
                ClusterSpec.ofNodes(List.of(new NodeSpec(
                        NodeId.of("primary"),
                        List.of(
                                Endpoint.of(Plane.MANAGEMENT, "jolokia", "http://broker:8161/console/jolokia"),
                                Endpoint.of(Plane.DATA, "core", "tcp://broker:61616"))))),
                CredentialSource.of(Credentials.usernamePassword("admin", System.getenv("BROKER_PASSWORD"))),
                ConnectOptions.defaults()))) {

    // Every subscription (an Artemis queue) with its backlog, on every node.
    Partial<ResourcePage> page = cluster.resources().read(ResourceQuery.of(ResourceClass.SUBSCRIPTION));
    for (Resource r : page.orThrow().items()) {
        // A backlog is exact, an estimate, or not reported; a missing value is never shown as zero.
        String backlog = r.attributes().get(MetricKeys.BACKLOG)
                .map(v -> (v.precision() == Precision.EXACT ? "exact " : "estimate ") + v.asLong())
                .orElse("unavailable");
        System.out.println(r.id() + " " + backlog);
    }

    // Send one message to a destination (an Artemis address).
    cluster.messages()
            .send(
                    SendTarget.destination(ResourceId.of("artemis.address", "orders")),
                    OutboundMessage.of(MessageBody.of("hello".getBytes(StandardCharsets.UTF_8))));
}
```

The other drivers connect the same way, and only the endpoints differ (the kinds a system offers are read
from `cluster.resources().kinds()`). A Kafka cluster is reached on its data plane:

```java
ConnectRequest kafka = new ConnectRequest(
        "kafka",
        ClusterSpec.ofNodes(List.of(new NodeSpec(
                NodeId.of("1"),
                List.of(Endpoint.of(Plane.DATA, "kafka", "broker-1:9092"))))),
        CredentialSource.none(),
        ConnectOptions.defaults());
```

A RabbitMQ node is reached on its management plane (HTTP API) and its data plane (AMQP 0-9-1), and its id is
the Erlang node name:

```java
ConnectRequest rabbitmq = new ConnectRequest(
        "rabbitmq",
        ClusterSpec.ofNodes(List.of(new NodeSpec(
                NodeId.of("rabbit@rabbit1"),
                List.of(
                        Endpoint.of(Plane.MANAGEMENT, "http", "http://rabbit1:15672"),
                        Endpoint.of(Plane.DATA, "amqp", "rabbit1:5672"))))),
        CredentialSource.of(Credentials.usernamePassword("admin", System.getenv("BROKER_PASSWORD"))),
        ConnectOptions.defaults());
```

These are the requests the driver tests build against real clusters
([`KafkaTestCluster`](openbroker-kafka/src/test/java/io/github/sudoitir/openbroker/kafka/KafkaTestCluster.java),
[`RabbitMqTestCluster`](openbroker-rabbitmq/src/test/java/io/github/sudoitir/openbroker/rabbitmq/RabbitMqTestCluster.java)).

- **Resources** are read by class (`DESTINATION`, `SUBSCRIPTION`, `CONSUMER`, …) or by a system's
  kind (`artemis.queue`), with standard attributes and metric keys (`openbroker.backlog`, …).
- **Operations** are previewed before they run: a preview states the change, an estimate and an
  etag; `execute(…, Precondition.ifMatch(etag))` refuses if the resource changed in between.
- **Results are honest.** A cluster-wide call returns a `Partial` naming each node's outcome. An
  error is a `BrokerException` with a gRPC status, a reason, and whether the request was sent.
- **A move can have a maximum.** `Selection.first(n)`, or a filter with a maximum, moves the first messages of a queue and no more,
  also while new ones arrive. RabbitMQ takes the first ones only; Artemis also takes a filter, for one node at a time, and refuses a
  target that can lose messages, such as one that drops them when it is full, as it does for every move, copy, dead-lettering and
  retry (ADR-0059). `messages().preview` shows what would
  happen first.
- **What only one system has** is reached through `cluster.unwrap(…)`: for Artemis
  `ArtemisManagement`, for Kafka its `Admin` client. The connection owns the `Admin`; closing the view
  it hands out does nothing, and its calls bypass the `CallInterceptor`.

## Modules

| Artifact | What it is |
| --- | --- |
| `openbroker-api` | The API you program against, and the driver SPI. Depends on JSpecify only. |
| `openbroker-support` | Shared helpers for drivers and consumers: the portable filter dialect, polling notifications, counter rates. |
| `openbroker-tck` | Abstract JUnit contract tests a driver extends. |
| `openbroker-artemis` | The Apache ActiveMQ Artemis driver: management over Jolokia, messages and notifications over Core. |
| `openbroker-kafka` | The Apache Kafka driver (2.1 and later): management over Admin, messages over the producer, consumer and share consumer. |
| `openbroker-rabbitmq` | The RabbitMQ driver (3.13 and later): management over the management HTTP API, messages over AMQP 0-9-1. |
| `openbroker-activemq` | The Apache ActiveMQ Classic driver (5.18 and later): management over Jolokia, messages over OpenWire. |
| `openbroker-opentelemetry` | Optional: maps the messaging observer to OpenTelemetry spans, metrics and W3C trace context. |
| `openbroker-spring-boot-starter` | Optional: everything a Spring Boot 4 application needs; add the drivers it uses. |
| `openbroker-spring-boot-autoconfigure` | Optional: the auto-configuration behind the starter. |
| `openbroker-bom` | Aligns the versions above. |

Java 25. The modules ship `module-info` descriptors (the driver an `Automatic-Module-Name`).

## Messaging

`cluster.transport()` is a messaging client with stated guarantees. A link declares its guarantee and
the driver refuses what it cannot keep (`UNIMPLEMENTED`). Sending is bounded, receiving is
credit-based, and a lost link is recovered by the driver under the rules below.

```java
Transport transport = cluster.transport().orElseThrow();
ResourceId orders = ResourceId.of("artemis.address", "orders");
ResourceId deadLetters = ResourceId.of("artemis.address", "orders.dead");

// At-least-once with deduplication: resends after a failure are deduplicated, in order.
SenderOptions sending = SenderOptions.defaults().withDeduplication(DeduplicationScope.SESSION).withOrdering(OrderingScope.GROUP);
try (Sender sender = transport.sender(SendTarget.destination(orders), Scope.whole(), sending)) {
    OutboundMessage message = OutboundMessage.of(MessageBody.of(payload))
            .withHeaders(MessageHeaders.builder().groupId("customer-7").build());
    // offer never blocks; Full says the bounded send buffer has no room.
    switch (sender.offer(message)) {
        case Offer.Accepted accepted -> accepted.receipt().thenAccept(receipt -> log(receipt.resent()));
        case Offer.Full full -> slowDown(full.inFlight(), full.bufferedBytes());
    }
    sender.send(message); // waits for room (up to maxBlock) and for the confirmation
    sender.flush(Duration.ofSeconds(10));
}

// Eight lanes on virtual threads; one group runs in order; the client retries up to 5 times.
ProcessorOptions processing = ProcessorOptions.defaults()
        .withConcurrency(8)
        .withOrdering(OrderingScope.GROUP)
        .withRetry(RetryPolicy.managed(5, Backoff.defaults()).withDeadLetter(SendTarget.destination(deadLetters)));
try (Processor processor = transport.process(
        ResourceId.of("artemis.queue", "orders"), Scope.whole(), processing, context -> {
            handle(context.message());
            return Disposition.accept(); // an exception or Release counts as a failed attempt
        })) {
    awaitShutdown();
}
```

Telemetry is a hook. Add `openbroker-opentelemetry` and pass the observer when connecting:

```java
ConnectOptions options = ConnectOptions.defaults().withObserver(OpenTelemetryMessaging.of(openTelemetry));
```

### What is lost or duplicated

| Guarantee | Link lost | Broker restart, no HA | Failover to a backup | Client dies | Answer lost |
| --- | --- | --- | --- | --- | --- |
| `AT_MOST_ONCE` send | unconfirmed may be lost, never resent (`UNAVAILABLE`, `IN_DOUBT`) | non-durable lost | unconfirmed may be lost | buffered lost | n/a |
| `AT_MOST_ONCE` receive | prefetched and handed-out lost | same | same | same | n/a |
| `AT_LEAST_ONCE` send | resent in order: no loss, duplicates possible (`resent=true`) | confirmed survive; unconfirmed resent | same | unconfirmed in the buffer lost | resent: duplicate possible |
| `AT_LEAST_ONCE` send, deduplicating | resent and deduplicated: no loss, no duplicate, order kept | same, within the dedupe window | same | as above | resent and deduplicated |
| `AT_LEAST_ONCE` receive, process | unsettled redelivered; a stale settle fails `DELIVERY_STALE` | redelivered | redelivered | redelivered | redelivered: duplicate |
| `TRANSACTED`, joined included | rolled back; commit fails `ABORTED`; redo | rolled back | rolled back | rolled back | `IN_DOUBT`; redo with the same dedupe ids |

After `giveUpAfter` a link is `FAILED`: pending receipts fail `UNAVAILABLE`, `IN_DOUBT`, and nothing is
resent. The dedupe window is reported by `Sender.deduplication()`.

## Kafka

`openbroker-kafka` supports Apache Kafka 2.1 and later, in ZooKeeper and KRaft mode, and refuses an older
cluster when it connects. It uses `kafka-clients` alone and reaches every cluster through the Admin API: nothing in
the module talks to ZooKeeper. What a cluster lacks is declared per feature, with
its reason, and never emulated:

| Capability | Needs | Otherwise |
| --- | --- | --- |
| `kafka.quorum` | KRaft mode | The quorum is not described; node health carries no voter state |
| `kafka.consumer-protocol-groups` | Kafka 4.0 with `group.version` 1 | Processors join with Kafka's classic protocol and its cooperative assignor |
| `kafka.share-groups` | Kafka 4.2 with `share.version` 1 | The share-group kind is not declared |
| `kafka.streams-groups` | `streams.version` 1 | Streams groups are not listed |
| `kafka.fenced-brokers` | KRaft and Kafka 4.0 | A fenced broker is missing from the nodes instead of shown as fenced |
| `kafka.eligible-leaders` | `eligible.leader.replicas.version` 1 | Partitions carry no `kafka.elr` attributes |
| `kafka.transaction-listing` | Kafka 3.0 (`ListTransactions`, KIP-664) | Transactional ids are listed from the coordinator; hanging transactions are not, and their kind is not declared |
| `kafka.preferred-election` | Kafka 2.2 (`ElectLeaders`) | A preferred election is refused before it is sent |
| `kafka.broker-config-write` | Kafka 2.3 (`IncrementalAlterConfigs`) | Broker settings are read, not changed |
| `kafka.reassignment` | Kafka 2.4 (`AlterPartitionReassignments`) | A replica move is refused before it is sent |
| `kafka.group-offset-delete` | Kafka 2.4 (`OffsetDelete`) | A subscription's offsets cannot be forgotten |
| `kafka.group-member-removal` | Kafka 2.4 (`LeaveGroup` with member ids) | Members cannot be removed from a group |
| `kafka.client-quotas` | Kafka 2.6 (`DescribeClientQuotas`) | Client quotas are not listed or changed |

Presence is read from the API versions every broker serves, never from a release label and never by a trial write:
a feature is available only when each broker that answered serves it, so a cluster in a rolling upgrade is assessed
at its oldest broker, and a broker that did not answer leaves the feature unknown. Each unavailable capability carries
its cause (`VERSION`, `MODE` or `CONFIGURATION`) and the release or setting that provides it. On a cluster in
ZooKeeper mode the controller quorum, fenced brokers, eligible leader replicas, share groups, streams groups and
consumer-protocol groups are unavailable with cause `MODE` ("Only on KRaft clusters") and no remedy, because no
setting changes the mode.

`verify` checks every broker on the address it advertises, in parallel and within the connect timeout, and
names each unreached broker and why (the name does not resolve, the connection is refused or times out, TLS
or authentication fails). A cluster below Kafka 3.3 reports no `metadata.version`, so its release is named by
the API versions it serves (the newest `Produce` and `Fetch` versions mark 2.1, `DescribeProducers` 2.8,
`ListTransactions` 3.0), read from the wire because the Admin API exposes no version table (ADR-0051).

- **Resources.** Brokers are nodes; topics, partitions, consumer groups, share groups, ACLs and
  transactional ids are kinds. Streams groups, and classic groups run by Kafka Streams, are listed
  read-only, because their offsets belong to the applications that run them. Changes are watched by polling, every `watch.interval`
  (ten seconds by default), including consumers joining and leaving a subscription.
- **Lag and counts are estimates.** Offset arithmetic overcounts on compacted and transactional
  topics, so every total says so.
- **Destructive operations are honest.** Purge and seek reset a group's committed offsets and fail
  `FAILED_PRECONDITION` while the group has members or is rebalancing, without removing them; an empty
  classic group can be rewound too. Truncate deletes records
  before an offset, with a preview, and is refused on a compacted topic. Moving, copying or deleting
  one message is unavailable, because a log cannot remove one record.
- **Hanging transactions** (`kafka.hanging-transaction`) are transactions the coordinator no longer
  tracks, open on a partition for longer than `transaction.max.timeout.ms`, which hold its last stable
  offset back so that `read_committed` consumers stall (KIP-664). They are listed on demand, never on the
  watch, for the cluster or one topic, and `RESOLVE` aborts one, previewing the records it holds back.
  A transaction the coordinator still lists heals itself and is not listed.
- **Broker configuration** (`kafka.broker-config`, class `CONFIGURATION`) is one resource per broker and `*` for the
  cluster-wide default. Settings are `kafka.config.<name>` attributes, never a secret; `kafka.config_read_only`
  names those only a restart changes and `kafka.config_sources` where each override comes from. `UPDATE` previews
  the change and applies a dynamic setting; a read-only or secret setting is refused before anything is sent.
- **A refused call names its ACL.** When the cluster refuses an Admin call for authorization, the failure is
  `PERMISSION_DENIED` and says which call it was and what Kafka checks for it (for example `describeLogDirs`,
  the Describe operation on the cluster resource). The error metadata carries the same three facts under
  `kafka.api`, `kafka.acl_operation` and `kafka.acl_resource`.
- **Unanswered partition attributes.** When Kafka refuses `describeLogDirs` for authorization on every broker, a
  partition listing still returns every partition, without sizes or replica attributes, and each partition carries
  `kafka.log_dirs_unavailable` (the refusal) and `kafka.log_dirs_permission` ("Describe on the cluster resource").
  When Kafka refuses `listPartitionReassignments`, no partition carries `kafka.reassignment`; each carries
  `kafka.reassignment_unavailable` and `kafka.reassignment_permission`. Any other failure of these calls fails the
  listing.
- **Browsing** reads committed records without joining a group.
- **Messaging.** Senders deduplicate within the producer session (`DeduplicationScope.SESSION`).
  Processors on a consumer or classic group settle by committing offsets, keep per-key order in lanes, and join
  transactions (KIP-447). A retry that is ordered, transacted or the default happens in place; an
  explicitly managed, unordered policy uses one retry topic per backoff step (`<topic>.retry-<n>`).
  Exhausted records go to `<topic>.dlt`. The processor refuses to open when a retry or dead-letter
  topic is missing and the account cannot create it.
- **Share groups** (Kafka 4.2 and later) are their own subscription kind: settlement per message, no
  ordering, at least once only, and the processor renews a record's lock while a slow handler runs.
  The broker counts attempts, so the default policy is the system's. From Kafka 4.4 with `share.version`
  2, the broker dead-letters to the group's configured topic; at `share.version` 1 a record past the
  delivery limit is archived with no copy, so choose a managed policy when you need the dead letter.
- **Security.** SASL (PLAIN, SCRAM, OAUTHBEARER with a refreshed bearer token), TLS and mutual TLS
  (`Credentials.None`). Hostname verification stays on.

## RabbitMQ

`openbroker-rabbitmq` supports RabbitMQ 3.13 and later, read from the management API's `rabbitmq_version`, and
refuses an older cluster when it connects. It manages the cluster through the management HTTP API and moves
messages over AMQP 0-9-1 with `amqp-client`; it needs no stream-protocol port.

A connection has one or more management endpoints (`http` or `https`, a base URL with an optional path prefix)
and, for messages, one or more data endpoints (`amqp` or `amqps`, `host:port`). Without a data endpoint the cluster
is read and changed, and every messaging capability says it needs one. The options are `rabbitmq.watch_interval`
(how often the polling watch and the queue-type cache refresh) and `rabbitmq.event_vhost` (the virtual host the
event-exchange queue lives in).

- **Mapping.** A virtual host is a namespace; an exchange a destination; classic queues, quorum queues and
  streams are three subscription kinds, because their verbs differ; bindings, exchange-to-exchange bindings,
  shovels and federation links are routes; policies and operator policies are policies; permissions and topic
  permissions are access rules; connections, channels and consumers are clients. Quorum and stream members are
  leader and follower placements, marked in sync or not.
- **Browse never consumes.** Only a stream is browsed, from an offset (`x-stream-offset`), and the messages stay
  where they are. Browsing a classic or quorum queue is refused `NOT_SUPPORTED` before any call: a get and requeue
  would change delivery counts, redelivery flags and order.
- **A queue is peeked at with its marks stated.** `messages().peek` shows up to 20 messages from the front of a classic or
  quorum queue and gives them back. They are marked redelivered, and a quorum queue raises their delivery count. Where that uses up a
  delivery limit, which by default it has from 4.0, or where a retry delay would hide the messages, the peek is
  refused until the request accepts it; accepted again and again, it loses messages. A limit of 0, and a negative one
  on 3.13, is refused in any case where returning a message drops it (ADR-0057).
- **A queue is moved without losing a message.** `messages().bulk` with `Selection.first(n)` and `MessageAction.Move`
  moves the first messages of a classic or quorum queue to another queue of its virtual host: it consumes, publishes with
  confirms, and acknowledges only what the target has confirmed. After an interruption a message may be in both queues,
  and the outcome says how many were moved, are left and are unknown. `messages().preview` shows the count, the room in the
  target and what would be refused, such as a target that drops its oldest messages when it is full (ADR-0056). Single
  messages cannot be chosen, copied or deleted.
- **Sends are confirmed and routed.** Every send uses publisher confirms and `mandatory`; a message the broker
  routed to no queue fails `NOT_ROUTED` (ADR-0035).
- **Etags say what they can tell apart.** RabbitMQ has no incarnation id, so every preview's basis is
  `CONFIGURATION`: a resource deleted and created again with the same configuration is not told apart (ADR-0034).
- **Destructive operations are honest.** Purge empties a classic or quorum queue's ready messages; a stream has
  no purge. A queue is deleted under the condition that it is empty only when nobody holds messages of it
  either, which RabbitMQ's own condition does not see; for a stream that takes 11 seconds, more than the default deadline. A queue that is named as another
  kind than it is, is refused (ADR-0058). Shovels, federation upstreams and users carry secrets the SDK
  cannot yet accept write-only, so they are read and deleted, never created.
- **Counts are estimates** where the management statistics are sampled, and say so.
- **A crash right after a queue is declared.** RabbitMQ writes a new quorum queue's membership to disk about every
  half second, so a whole-cluster crash within that window can lose the queue's members and the messages it had
  confirmed. That is the broker's behaviour, not the driver's; a queue that has been in use is not affected.
- **Events** come from the event exchange (`rabbitmq_event_exchange`) when it is enabled and the account may bind
  to it, and from a polling watch otherwise; the `notifications` capability says which.
- **Messaging.** Receivers consume with manual acknowledgements and `basic.qos`; settlement is by acknowledgement,
  with no transacted batch. The client's own recovery is off: links are reopened by the SDK's supervisor, and a
  settlement after a channel was lost fails `DELIVERY_STALE`.

## ActiveMQ Classic

`openbroker-activemq` supports Apache ActiveMQ Classic 5.18 and later. It manages a broker through the Jolokia agent
in its web console and moves messages over OpenWire with `activemq-client` 6.x, which talks to 5.18 and 6.x brokers
alike.

Each node is declared with an `openwire` data endpoint (`tcp://host:port` or `ssl://host:port`, with no transport
options) and, optionally, a `jolokia` management endpoint (`http://host:8161/api/jolokia`). The declared nodes are
the brokers of a network, each with a store of its own, unless `activemq.store_groups` says which of them share one
store. The options are `activemq.watch_interval` (how often the polling watch reads the broker) and
`activemq.store_groups` (see below).

- **Store groups.** `activemq.store_groups` lists the nodes that share one store: groups separated by `;`, the node
  ids of a group separated by `,`. In a group one node holds the store's lock and serves, and the others wait; a
  node in no group is a broker of its own. Each group is one cluster member (a group of several is named by its
  node ids joined with `+`), and two nodes of one group serving at once are refused (ADR-0046, ADR-0052).

  ```java
  // One shared-store pair (a primary and its standby):
  Map.of("activemq.store_groups", "broker-a,broker-b");
  // A network of two brokers, each a shared-store pair:
  Map.of("activemq.store_groups", "broker-a1,broker-a2;broker-b1,broker-b2");
  // A network of independent brokers: no option.
  ```

  **Migration.** Before 0.23.0 every declared node was one shared-store group. A connection that declares several
  nodes and no `activemq.store_groups` is now a network: a shared-store pair must declare itself with
  `activemq.store_groups=<primary>,<standby>`. Without it the standby is reported as a second member that is
  `STANDBY`, and lists nothing.
- **Work on a network runs where the scope says.** A call scoped to a node runs on that node's broker. A listing on
  the whole cluster reads the live node of every broker, in one page with each row placed on its node and each
  node's outcome in the result; a purge, delete or create on the whole cluster runs on every broker with one outcome
  per node. A browse, a count and a message action read or change one broker, so on a network scope them to one node
  (a message by id names its node in its shard). A send on the whole cluster goes to the broker that served last,
  then the others.
- **Network links.** `activemq.network-bridge` (class `ROUTE`, route class `LINK`, listing only) lists each live
  bridge a broker's network connectors hold, named `<connector>/<remote broker>`, with the remote broker as the route's target, the connector's name
  (`activemq.network_connector`), `activemq.duplex` and the bridge's counters. A connector whose peer is down holds
  no bridge, so it lists none. Match a bridge's remote broker name to a node's `BrokerName` to draw a link between
  members.

- **Management is optional.** Recent brokers ship the console bound to the loopback address, limited to the
  `admins` group, checking the `Origin` header and refusing management writes. Each of these, and a missing
  endpoint, is reported as an unavailable capability with the remedy for its cause (`ActiveMqRemedies`); sending,
  receiving and browsing still work over OpenWire.
- **Mapping.** A queue is a subscription (`activemq.queue`) with browse, count, purge, send, receive, and move,
  copy, delete and retry of messages; a topic is a destination; durable subscriptions, connections, consumers and
  producers are listed. The broker also moves a message that it has already dispatched to a consumer, which may still process it. Etags do not name an incarnation (ADR-0034); a delete's etag holds the queue's size.
- **Failover is the driver's.** The driver dials the node of a store group that served last, then the others of the
  group, and names the serving node on every link event; the client's `failover:` transport is not used, and two
  nodes of one group serving at once are refused (ADR-0046, ADR-0052).
- **Queue attributes.** Besides the standard ones, an `activemq.queue` carries `activemq.dead_letter`,
  `activemq.producer_flow_control` (whether the broker slows producers when the queue's memory fills),
  `activemq.memory_limit_bytes` and `activemq.max_browse_page_size`, read from the queue's MBean with its other
  attributes. One the broker does not report is absent, never 0.
- **Browse reads a window.** The broker browses from the head up to its `maxBrowsePageSize`, which the driver reads
  from the queue when management answers. A page that ended
  there says so in `BrowsePage.bound()`, with the configuration that widens it (ADR-0047). The total of all
  messages is exact; a filtered total is exact only when the window covered the queue.
- **Message actions report each message.** Actions by id list every message not done; actions by filter use the
  broker's matching operations; retry runs only on a dead-letter queue. A queue is one when the broker says so
  (`DLQ=true`, which is so only after something was dead-lettered into it) or when it is named `ActiveMQ.DLQ` or
  starts with `ActiveMQ.DLQ.`, the defaults of the shared and the individual strategy; `activemq.dead_letter` follows
  the same rule. A custom dead-letter prefix is recognised by the broker's flag alone.
- **Honest declarations.** No deduplication, so a resend after recovery can duplicate. Retries are managed in the
  client, since the broker counts none itself. A send to a topic with no subscriber succeeds. Scheduled delivery,
  receiving from topics and durable subscriptions, and XPath selectors are `UNIMPLEMENTED`.
- **Security.** TLS hostname verification stays on unless the TLS material turns it off; there is no trust-all
  path. Object message bodies are returned as bytes and never deserialized, and an object send is refused.
  Composite and option-carrying destination names are refused.
- **Events** come from polling the queue, topic and consumer listings, which also reports consumers attaching and
  detaching. Advisory topics are not read.

## Spring Boot

`openbroker-spring-boot-starter` gives a Spring Boot 4 application its OpenBroker clients as beans. It is the
only place Spring appears: the API and the drivers stay framework-free, and the build enforces it.

```xml
<dependency>
  <groupId>io.github.sudoitir</groupId>
  <artifactId>openbroker-spring-boot-starter</artifactId>
</dependency>
<dependency>
  <groupId>io.github.sudoitir</groupId>
  <artifactId>openbroker-kafka</artifactId>
</dependency>
```

- **Nothing to configure** when Spring Boot already knows the broker. With a Kafka or Artemis driver on the
  class path, `spring.kafka.*`, `spring.artemis.*`, `@ServiceConnection` or Docker Compose give a
  connection named `kafka` or `artemis`, with its endpoints, security protocol, SSL bundle and (for Kafka
  `PLAIN` and `SCRAM-*`) the login from `sasl.jaas.config`. Spring states no Artemis management endpoint,
  so its management facets stay unavailable, and its health is `UNKNOWN`, until you add one. An
  `openbroker.connections.<name>` of the same name is laid over the derived connection key by key (nodes
  merge by id, other lists replace), and `openbroker.spring-connections.enabled=false` turns derivation off.
- **Connections in `application.yml`.** Each `openbroker.connections.<name>` binds the SDK's own records
  (`SenderOptions`, `ProcessorOptions` and the rest) over their own defaults, so setting one key keeps every
  other default. Credentials name their form. TLS comes from a Spring SSL bundle (`options.ssl-bundle`),
  read again on every connect, so a reloaded bundle reaches the next connection.

```yaml
openbroker:
  client:
    connect-timeout: 5s
  connections:
    orders:
      system: kafka
      cluster:
        cluster-endpoints:
          - { plane: data, protocol: kafka, address: "broker-1:9093" }
          - { plane: data, protocol: kafka, address: "broker-2:9093" }
        options:
          security.protocol: SASL_SSL
          sasl.mechanism: SCRAM-SHA-512
      credentials:
        form: username-password
        username: orders-app
        password: ${ORDERS_PASSWORD}
      options:
        ssl-bundle: kafka
      sender:
        guarantee: at-least-once
      processor:
        concurrency: 4
    billing:
      system: artemis
      cluster:
        nodes:
          - id: primary
            endpoints:
              - { plane: management, protocol: jolokia, address: "http://artemis:8161/console/jolokia" }
              - { plane: data, protocol: core, address: "tcp://artemis:61616" }
      credentials:
        form: username-password
        username: billing-app
        password: ${BILLING_PASSWORD}
```

- **Beans by name.** Each connection is a `ClusterConnection` and a `Transport` bean (`ordersClusterConnection`,
  `ordersTransport`), qualified by its name and primary when it is the only one. Your own bean of the same name
  wins. A `CredentialSource` bean qualified with the connection's name wins over its credentials. A wrong
  connection (a misspelt option, a value out of range, a missing driver, a dead-letter target in YAML) fails the
  start naming the connection and the key, never a value.
- **Runtime connections.** An application that opens connections from its own store gets the same pieces:
  the `BrokerDrivers` bean, `OpenBrokerConnectOptions.forConnection(name, system, tls)` (your interceptor,
  clock, observers and `ConnectOptionsCustomizer`s over the `openbroker.client.*` defaults) and
  `SslBundleTls.forBundle(...)`. Health and the processor lifecycle are not applied to them.
- **Health, metrics, tracing.** With Actuator, `openbroker` health has one indicator per connection:
  up while the cluster describes its nodes (a partial answer counts), down with the reason otherwise, with a
  deadline (`openbroker.health.timeout`) and at most one check at a time; the first check ever is `UNKNOWN`,
  not down, if it passes the deadline. Metrics go to Micrometer when a
  `MeterRegistry` is present and spans to OpenTelemetry when an `OpenTelemetry` bean is; with both, nothing is
  counted twice. Metrics are tagged with the connection, system and operation, not the destination (too many
  distinct values); spans carry it. `openbroker.tracing.inject-context=false` stops sends writing trace context into the message,
  for tools that relay messages other producers wrote.
- **Lifecycle.** Register processors with `OpenBrokerProcessors`: they start when the application is ready (after its runners) and
  stop within their `stopGrace` before any connection closes; the drivers close last.

## Writing a driver

A driver implements `io.github.sudoitir.openbroker.spi.BrokerDriver` and is registered in
`META-INF/services/io.github.sudoitir.openbroker.spi.BrokerDriver`. It declares its kinds, capabilities and
connection options, and extends the TCK's contract tests with a `TckEnvironment` for a real broker. The guide
is [docs/writing-a-driver.md](docs/writing-a-driver.md); `openbroker-artemis` is the reference.

## Security

[SECURITY.md](SECURITY.md) says how to report a vulnerability, what a driver promises, and how to verify a jar from Maven
Central.

## Decisions

The design is recorded in [`docs/adr/`](docs/adr/); the [index](docs/adr/README.md) lists every decision in order.

## Trademarks

Apache ActiveMQ, ActiveMQ Artemis and Artemis are trademarks of the Apache Software Foundation. Other
broker names are trademarks of their owners. OpenBroker is not affiliated with or endorsed by them; it
names them only to say which systems it works with. See [NOTICE](NOTICE).

Licensed under the [Apache License 2.0](LICENSE).
