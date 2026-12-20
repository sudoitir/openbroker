# Design: An ActiveMQ Classic connection may be a network of brokers

See proposal.md for why. The API contract comes first, so a consumer can be built against it while the drivers
change. Decisions and the alternatives rejected follow.

## Context

- `ActiveMqNodes.describe` throws `ServingNode.twoServing` when more than one declared node answers `Slave=false`;
  `members()` returns one `ClusterMember("shared-store")`; every `NodeDescription` carries
  `Membership.group = "shared-store"`.
- `Cluster.management(deadline, among)` returns the first node, last-served first, that answers `Slave=false`.
  `ActiveMqResources.read` calls it once per scope and lists only that node; `ActiveMqAdmin.session` calls it with
  every node; `ActiveMqOperations` with the scoped nodes.
- The messaging plane holds one shared OpenWire connection (`ActiveMqMessages.connection`), dialled by
  `Serving.dial` over `ServingNode.dialOrder(all nodes)`; `ServingNode` remembers one last-served node.
- `NodeSpec` has no options; connection options are `ClusterSpec.options`, validated by `ConnectionSchema` (an
  unknown key is refused). So a per-node fact has to be a cluster option.
- `ActiveMqAdmin.isDeadLetter` and `ListRows.queue` read only the queue MBean's `DLQ` attribute.
- `ArtemisMessages.eachId` counts a `true` reply as done, records a refused reply as not done, and drops an `ok`
  reply whose value is `false`.
- `KafkaErrors.map` gives `ClusterAuthorizationException` one fixed text. `ReplicaLogs.read` already contains a
  per-broker failure; `ReplicaMoves.reassignments` (called from `Partitions.resources` when the reassignment
  attribute is wanted) does not, so a refused `listPartitionReassignments` fails the listing.
- `ClusterFeatures.assessments` reports consumer-protocol, streams, share and ELR from their feature levels
  (`causeOf(level)`, `enable(...)`), whatever the mode; fenced brokers is `MODE` only when not KRaft; quorum is
  already `MODE` on ZooKeeper.

## Goals / Non-Goals

**Goals:** connect a Classic network of brokers, with or without shared-store standbys; keep a shared-store pair
working when declared; run node-scoped work on the named node; report network links with existing model types;
recognise Classic dead-letter queues by their default names; report every Artemis id not retried; make Kafka
refusals and ZooKeeper-mode capabilities say what they are.

**Non-Goals:** discovering the members of a network from one seed (Classic reports its bridges, not its peers'
endpoints, so nodes stay declared); creating or changing network connectors; reading a broker's destination policy
map (Jolokia exposes no MBean for it, so a custom dead-letter prefix is not recognised by name, only by the `DLQ`
attribute); merging one queue's rows across brokers into one resource (each broker's queue is its own resource,
placed on its node, as the Artemis driver reports a queue per node).

## API contract

### ActiveMQ Classic: the option

```java
public final class ActiveMqOptions {
    /** Which declared nodes share one message store. */
    public static final String STORE_GROUPS = "activemq.store_groups";
}
```

Added to `ActiveMqOptions.SCHEMA` as `OptionSpec(STORE_GROUPS, STRING, required=false, sensitive=false,
default=Optional.of(""), allowedValues=[], description, plane=Optional.empty())`. Description text:
"Which declared nodes share one message store: groups separated by ';', the node ids of a group separated by ','
(such as broker-a1,broker-a2;broker-b1,broker-b2). A node in no group has its own store. At most one node of a group
serves; nodes of different groups are brokers of one network."

Grammar, checked by `ActiveMqDriver.requireShape` before anything is sent (`INVALID_ARGUMENT`, `NOT_SENT`):

| Input | Result |
| --- | --- |
| absent or blank | every node is its own group |
| `a,b` | one group {a, b}; any other declared node alone |
| `a,b;c,d` | two groups |
| ` a , b ;` | whitespace and empty groups ignored: {a, b} |
| `a` | allowed: a group of one (same as not listing it) |
| `a,x` with no node `x` | refused: "activemq.store_groups names node x, which this connection does not declare." |
| `a,b;b,c` | refused: "activemq.store_groups puts node b in two groups; a node shares at most one store." |

**Group id.** A group of one node is named by the node id; a group of several by its node ids in declared order,
joined with `+` (`broker-a1+broker-a2`). It is `ClusterMember.nativeId` and `Membership.group` of each node.

### ActiveMQ Classic: behaviour by scope

| Call | One group (a broker or a declared pair) | Several groups (a network) |
| --- | --- | --- |
| `nodes().describe(scope)` | as today | every scoped node described; `FAILED_PRECONDITION` (`twoServing`) only when two nodes of one group serve, naming them and the group |
| `nodes().members(scope)` | one member | one member per group, its replicas the group's nodes' OpenWire endpoints |
| `resources().read`, whole scope | the live node | the live node of every group, one page holding every row, each row placed on its node; each node's outcome in the `Partial`; a group with no live node is `FAILED` with the standby message |
| `resources().read`, node scope | that node if live, else the failure | the same |
| `operations().preview` | the live node | node scope: that node's group; whole scope: every group, estimates summed (exact only when every group answered) |
| `operations().execute` | the live node | node scope: that node's group; whole scope: every group, one outcome per node |
| message `bulk`, `actOnIds` | the live node | the group of the node the scope names; a `MessageRef`'s shard names its node; whole scope on several groups is refused `INVALID_ARGUMENT`: "This cluster is a network of N brokers; scope message actions to one node." |
| `browse` | the live node | must be scoped to one node: whole scope refused `INVALID_ARGUMENT` "Browse reads one broker; scope it to one node instance." |
| `send` | the live node | node scope: that node's group; whole scope: the group that served last, then the others in declared order (the network forwards) |
| receivers, watch | as today | one OpenWire connection per group; a receiver scoped to a node uses that group's connection |
| `LinkEvent.servedBy` | the node of the handshake | the same, per group |

"Live node of a group" is the first node of the group, last-served-in-that-group first, that answers `Slave=false`
(management) or opens a transport (messaging). `ServingNode` keeps one last-served node per group id.

### ActiveMQ Classic: network bridges

```java
public final class ActiveMqKinds {
    /** A live bridge a broker's network connector holds to a remote broker. */
    public static final KindId NETWORK_BRIDGE = KindId.of("activemq.network-bridge");
    /** The network connector that made the bridge. */
    public static final String NETWORK_CONNECTOR = "activemq.network_connector";
    /** True when the bridge is the accepting side of a duplex connector. */
    public static final String DUPLEX = "activemq.duplex";
}
```

The kind is `ResourceClass.ROUTE`, verbs `LIST` only. One row per bridge per node:

- id: `activemq.network-bridge/<remote broker name>`, one placement `Placement.instance(<node read>)`;
- `StandardAttributes.ROUTE_CLASS = RouteClass.LINK`;
- `StandardAttributes.ROUTE_TARGET = new RouteEndpoint.Remote(<remote address as tcp://host:port or ssl://host:port,
  or the bridge's reported URI>, <remote broker name>)`; no `ROUTE_SOURCE` (a bridge forwards on demand, for every
  destination its filters allow);
- raw `activemq.network_connector` (the connector's name), `activemq.duplex`;
- `MetricKeys.ENQUEUED` and `MetricKeys.ACKNOWLEDGED` from the bridge's counters, when reported.

Read with one Jolokia `search` and one batched `read` per live node:
`org.apache.activemq:type=Broker,brokerName=*,connector=networkConnectors,networkConnectorName=*,networkBridge=*` and
`…,connector=duplexNetworkConnectors,…`. A consumer draws a link between two members by matching a bridge's
remote broker name to a member node's `NodeDescription.name` (`BrokerName`). A network connector whose peer is down
holds no bridge, so it yields no row. **To confirm while implementing:** the exact ObjectName pattern and the
attribute names (`RemoteAddress`, `RemoteBrokerName`, `LocalBrokerName`, `CreatedByDuplex`, `EnqueueCounter`,
`DequeueCounter`) are taken from the ActiveMQ `NetworkBridgeViewMBean` as remembered, not from documentation (the
documentation lookup was out of quota); `ActiveMqNetworkIT` asserts them against the real broker, and the task fixes
the names it finds.

No SPI type is added: a link between brokers is a route of class `LINK` with a remote target, as Artemis bridges and
RabbitMQ federation links already are.

### ActiveMQ Classic: dead-letter queues

A queue is a dead-letter queue when its MBean says `DLQ=true`, or its name is `ActiveMQ.DLQ`, or its name starts with
`ActiveMQ.DLQ.`. `ListRows.queue` sets `activemq.dead_letter` from the same rule (one static `DeadLetters.is(name,
dlqAttribute)` used by both), and `MessageAction.Retry` accepts such a queue.

### Artemis: by-id outcomes

`eachId` adds every id whose reply is `ok` with value `false` to `BulkOutcome.notDone`. `notDoneReason` joins the
distinct reasons with "; ":

| Action | Reason for a `false` reply |
| --- | --- |
| retry | "The broker did not retry N of the messages: it no longer holds them, or they carry no original address to return to." |
| move | "The broker did not move N of the messages: it no longer holds them." |
| copy | "The broker did not copy N of the messages: it no longer holds them." |
| delete | "The broker did not delete N of the messages: it no longer holds them." |
| dead-letter | "The broker did not send N of the messages to the dead-letter address: it no longer holds them." |

`Errors.refusal` uses "status <n>" when the error text is null **or blank**.

### Kafka: refusals that name the call

```java
public final class KafkaErrors {
    public static final String API = "kafka.api";                   // such as "describeLogDirs"
    public static final String ACL_OPERATION = "kafka.acl_operation"; // such as "DESCRIBE"
    public static final String ACL_RESOURCE = "kafka.acl_resource";   // such as "CLUSTER"

    /** A call the driver makes, with the ACL Kafka checks for it. */
    public record Call(String api, String aclOperation, String aclResource) {}

    public static BrokerException of(Throwable failure, @Nullable NodeId node, Call call);
}
```

`Await.get(KafkaFuture<T>, Call)` maps through it. For `ClusterAuthorizationException` (and a
`TopicAuthorizationException` or `GroupAuthorizationException` from a call that names one) the message is
"The account may not <api>: Kafka needs the <Operation> operation on the <resource> resource for it", where
`<Operation>` is the ACL operation in title case with words split (`DESCRIBE_CONFIGS` → "Describe configs") and
`<resource>` is the lower-case resource type ("cluster"). The three metadata keys carry the raw values. Without a
`Call`, the text is "The account is not authorized for this cluster-level operation" (the "Describe or Alter" guess is
removed).

The calls that pass one (ACL per Kafka's authorization table; **to confirm** against the Kafka documentation while
implementing, since the lookup was out of quota):

| Call site | api | operation | resource |
| --- | --- | --- | --- |
| `Acls.all` | describeAcls | DESCRIBE | CLUSTER |
| `Acls` create, delete | createAcls / deleteAcls | ALTER | CLUSTER |
| `Partitions.logDirs` | describeLogDirs | DESCRIBE | CLUSTER |
| `ReplicaMoves.reassignments` | listPartitionReassignments | DESCRIBE | CLUSTER |
| `ReplicaMoves` alter, cancel | alterPartitionReassignments | ALTER | CLUSTER |
| leader election | electLeaders | ALTER | CLUSTER |
| `BrokerConfigs` read | describeConfigs | DESCRIBE_CONFIGS | CLUSTER |
| `BrokerConfigs` write | incrementalAlterConfigs | ALTER_CONFIGS | CLUSTER |
| client quotas read, write | describeClientQuotas / alterClientQuotas | DESCRIBE_CONFIGS / ALTER_CONFIGS | CLUSTER |
| quorum | describeMetadataQuorum | DESCRIBE | CLUSTER |

### Kafka: partition attributes left unanswered

| Refused call | What each partition carries instead |
| --- | --- |
| `describeLogDirs` (every broker refused for authorization) | no size or replica attributes; `kafka.log_dirs_unavailable` = the refusal's message; new `kafka.log_dirs_permission` = "Describe on the cluster resource" |
| `listPartitionReassignments` | no `kafka.reassignment`; new `kafka.reassignment_unavailable` = the refusal's message; new `kafka.reassignment_permission` = "Describe on the cluster resource" |

Any other failure of these calls is thrown as today. The permission value is "<Operation> on the <resource> resource"
from the `Call`, so it reads the same everywhere.

### Kafka: ZooKeeper mode

When `mode == ZOOKEEPER`, `assessments()` reports for `QUORUM`, `FENCED_BROKERS`, `ELIGIBLE_LEADERS`,
`SHARE_GROUPS`, `STREAMS_GROUPS` and `CONSUMER_PROTOCOL_GROUPS`:
`Assessment.unavailable("Only on KRaft clusters: <what> needs KRaft mode, and this cluster runs in ZooKeeper mode.",
Cause.MODE, Optional.empty())`, where `<what>` is "the controller quorum", "listing fenced brokers", "eligible leader
replicas", "share groups", "streams groups", "consumer-protocol groups". KRaft and unknown mode are unchanged.

## Decisions

1. **The store group is a cluster option, not a `NodeSpec` field.** `NodeSpec` is a neutral API record, and a
   store group is Classic's alone (Artemis reads its pairs from the broker). A namespaced option keeps `openbroker-api`
   unchanged. *Rejected:* adding `Map<String,String> options` to `NodeSpec` (an API change every driver and consumer
   would carry for one driver's fact); a per-node key `activemq.store_group.<node>` (the schema refuses unknown keys,
   and an open key set cannot be declared in `ConnectionSchema`).
2. **Default: each node its own group.** Two brokers that both serve are, without more information, two brokers.
   The old default made the common topology impossible to connect, and a declared pair is one option away.
   *Rejected:* keeping "all one group" as the default and adding a "network" flag: it keeps the failing default, and a
   network with standby pairs could not be expressed by a flag.
3. **Links are routes of class `LINK`.** The model already has them (Artemis bridges, RabbitMQ federation links), so a
   consumer that draws routes draws these. *Rejected:* a new `ClusterMember` field for peers (an API change, and
   bridges have their own counters and state, which is what a resource carries).
4. **Fan out per group, not per node.** A standby holds no queues and serves no client, so reading it costs a call and
   adds nothing; the group's live node answers for the group.
5. **Dead-letter by default names only.** The two defaults cover the shared and the individual strategy as shipped;
   a custom prefix still works through the broker's `DLQ` flag once it has dead-lettered anything. *Rejected:* an
   option listing custom prefixes (speculative until someone needs it).
6. **Kafka: the call site names the ACL.** The exception does not say which API was refused, so only the caller can.

## Risks / Trade-offs

- An adopter with a shared-store pair that upgrades without setting `activemq.store_groups` sees two brokers, one
  of them a standby that holds no lock; `describe` reports it `STANDBY` and listings skip it, so nothing breaks
  silently, but the members are two. The release note and the README state the migration.
- The bridge MBean names are unconfirmed (see above); the IT is the check.
- Fan-out doubles management calls on a two-broker network; it is one batched read per live node, as for Artemis.

## Migration

Set `activemq.store_groups=<node>,<node>` for each shared-store pair. Nothing to do for a single broker. A network of
brokers connects with no option.

## ADR

`docs/adr/0052-an-activemq-classic-connection-is-a-network-of-store-groups.md` (Nygard): context (one group, the
failure on a network), decision (store groups by option, default one node per group, links as `LINK` routes, work per
group), consequences (the behaviour break and its migration; no API change), alternatives (decisions 1 to 3).
