# Proposal: An ActiveMQ Classic connection may be a network of brokers

## Why

The ActiveMQ Classic driver treats every declared node as one shared-store group: at most one node may hold the store
lock, and two serving nodes fail `FAILED_PRECONDITION`. A network of brokers (independent stores joined by network
connectors, the most common Classic topology after a single broker) therefore cannot be connected at all: both
brokers serve, and every call fails with "both serve, but the declared nodes are one shared-store group". Even where
it could connect, management and messaging always use the first live node, so a call scoped to the second broker
runs on the first, and listings miss everything the second broker holds.

Three smaller gaps sit next to it:

- **Classic dead-letter queues.** A dead-letter queue is recognised only by the queue MBean's `DLQ` attribute. A
  queue named `ActiveMQ.DLQ` (the shared strategy's default) or `ActiveMQ.DLQ.<type>.<name>` (the individual
  strategy's default) that was created before anything was dead-lettered reads `DLQ=false`, so retrying from it fails
  "not a dead-letter queue".
- **Artemis retry by id.** `retryMessage(long)` answers `false` when the broker holds no such message or the message
  carries no original address. The driver counts neither as done nor as not done, so the outcome says nothing about
  the ids it did not retry.
- **Kafka authorization and mode.** Every `ClusterAuthorizationException` gets one fixed text ("needs the Describe or
  Alter operation on the cluster resource") whatever was refused. A refused `listPartitionReassignments` fails a whole
  partition listing. On a ZooKeeper-mode cluster, KRaft-only capabilities are reported as unavailable for a version or
  a setting, with a `kafka-features.sh` remedy that cannot work there.

## What Changes

- **ActiveMQ Classic: store groups.** A new connection option `activemq.store_groups` declares which nodes share one
  store (`a1,a2;b1,b2`). A node in no declared group is its own group. Each group is one broker of the network: at most
  one of its nodes serves, and `FAILED_PRECONDITION` for two serving nodes applies only inside a group. Each group is
  one `ClusterMember`, and each node's `Membership.group` names its group.
- **ActiveMQ Classic: work runs where the scope says.** Management and messaging pick the live node per group. A call
  scoped to a node runs on that node's group; a whole-cluster listing reads the live node of every group and reports
  each node's outcome; a whole-cluster write runs on every group with per-node outcomes; a browse on a cluster of more
  than one group must be scoped to one node; a send goes to one live node.
- **ActiveMQ Classic: network links.** A new kind `activemq.network-bridge` (class `ROUTE`, route class `LINK`) lists
  each live bridge a broker's network connectors hold, read through Jolokia, with the remote broker as a
  `RouteEndpoint.Remote`.
- **ActiveMQ Classic: dead-letter queues by name.** A queue is a dead-letter queue when the broker says so, or when it
  is named `ActiveMQ.DLQ` or starts with `ActiveMQ.DLQ.`. Retry accepts such a queue; listings flag it.
- **Artemis: retry reports each id.** A by-id action the broker answers `false` for lists that id as not done, with a
  reason that names the action. A refusal with an empty error text names the HTTP status.
- **Kafka: refusals name the call.** A cluster-authorization refusal names the Admin call refused, the ACL operation
  and the resource type, in its message and in error metadata (`kafka.api`, `kafka.acl_operation`,
  `kafka.acl_resource`).
- **Kafka: partial partition reads.** A refused `describeLogDirs` or `listPartitionReassignments` leaves those
  attributes unanswered on each partition, with the reason, instead of failing the listing.
- **Kafka: mode.** On a ZooKeeper-mode cluster every KRaft-only capability (controller quorum, fenced brokers,
  eligible leader replicas, share groups, streams groups, consumer-protocol groups) is unavailable with cause `MODE`,
  the reason "Only on KRaft clusters", and no remedy.
- **BREAKING (behaviour):** an ActiveMQ Classic connection that declares several nodes and no `activemq.store_groups`
  is now a network of independent brokers, not one shared-store group. A shared-store pair must be declared:
  `activemq.store_groups=<primary>,<standby>`.
- A new ADR-0052 records the store-group model.

Drivers touched: `openbroker-activemq`, `openbroker-artemis`, `openbroker-kafka`, and `openbroker-tck` (a
network-of-brokers fixture). `openbroker-api` is unchanged: no SPI type is added. The public additions are
`ActiveMqOptions.STORE_GROUPS`, `ActiveMqKinds.NETWORK_BRIDGE` and its attribute keys, three `KafkaErrors` metadata
keys and three `KafkaKinds` attribute keys. The behaviour change is breaking, so the release is a minor bump:
**0.23.0**.

## Capabilities

### New Capabilities

None.

### Modified Capabilities

- `broker-sdk-activemq`: store groups replace the single shared-store group; node-scoped work; network bridges;
  dead-letter queues recognised by name.
- `broker-sdk-artemis`: a by-id action reports each id the broker did not act on.
- `broker-sdk-kafka`: cluster-authorization refusals name the call; refused log-dir and reassignment reads leave
  those attributes unanswered; KRaft-only capabilities on a ZooKeeper-mode cluster are unavailable by mode.

## Impact

- `openbroker-activemq`: `ActiveMqOptions`, `ActiveMqDriver.requireShape`, `internal/ClusterContext`,
  `internal/NodeHandle`, `internal/ServingNode`, `internal/admin/{ActiveMqNodes,Cluster,ActiveMqResources,ActiveMqOperations,ActiveMqAdmin,ListRows,Catalog}`,
  `ActiveMqKinds`, `internal/messaging/{ActiveMqMessages,Serving,ActiveMqTransport,OpenWireSession}`, README.
- `openbroker-artemis`: `internal/ArtemisMessages.eachId`, `internal/Errors.refusal`.
- `openbroker-kafka`: `admin/{KafkaErrors,Await,Acls,Partitions,ReplicaLogs,ReplicaMoves,ClusterFeatures,KafkaKinds}`
  and the other call sites listed in design.md.
- Tests: unit tests per class; a two-broker network fixture with a duplex connector (`ActiveMqNetworkIT`), the
  existing shared-store pair ITs kept and given the option.
- Docs: `docs/adr/0052-...`, the driver section of the README.
