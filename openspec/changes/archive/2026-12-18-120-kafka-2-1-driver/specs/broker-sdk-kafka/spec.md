## MODIFIED Requirements

### Requirement: Kafka is a driver of the SDK
The driver SHALL register the system `kafka` through `ServiceLoader`, declare Kafka 2.1 and later as its supported versions, in ZooKeeper and KRaft mode, and connect from bootstrap endpoints given as the cluster's endpoints. It SHALL refuse a cluster below 2.1 at verify with `FAILED_PRECONDITION`, naming what was found, before any Admin call, depend on no framework and reach Kafka through the Admin API only.

#### Scenario: A cluster that reports no metadata version
- **WHEN** a cluster below Kafka 3.3 reports no `metadata.version`
- **THEN** it is named from the API versions it serves, read from `ApiVersions` on the wire: the newest `Produce` and `Fetch` versions of Kafka 2.1 name 2.1, `DescribeProducers` names 2.8 and `ListTransactions` names 3.0

#### Scenario: Connecting to a supported cluster
- **WHEN** a consumer connects with the system `kafka` and the bootstrap endpoints of a Kafka 4.x cluster
- **THEN** the connection reports every broker as a node, and the controller quorum in the cluster's health

#### Scenario: A ZooKeeper cluster at 3.0
- **WHEN** a consumer verifies a connection to a Kafka 3.0 cluster in ZooKeeper mode
- **THEN** verify succeeds, the connection description says "at least 3.0, ZooKeeper mode", and every broker is a node

#### Scenario: A Kafka 2.1 cluster
- **WHEN** a consumer verifies a connection to a Kafka 2.1 cluster
- **THEN** verify succeeds, the connection description says "at least 2.1, ZooKeeper mode", every broker is a node, and each feature the cluster lacks is unavailable with the release that has it

#### Scenario: A Kafka 2.8 cluster
- **WHEN** a consumer verifies a connection to a Kafka 2.8 cluster
- **THEN** verify succeeds, the connection description says "at least 2.8, ZooKeeper mode", every broker is a node, and `kafka.transaction-listing` is unavailable with the reason that it needs Kafka 3.0 or later

#### Scenario: An unsupported cluster
- **WHEN** a consumer verifies a connection to a Kafka 2.0 cluster
- **THEN** verify fails with `FAILED_PRECONDITION` and `UNSUPPORTED_VERSION` before any Admin call, and the reason says the cluster runs a Kafka before 2.1, names the Produce and Fetch versions it serves and names the supported range

#### Scenario: A cluster that answers nothing
- **WHEN** no broker answers the API version request of a cluster that reports no `metadata.version`
- **THEN** the cluster is neither named nor refused on that silence

### Requirement: The Kafka driver passes the TCK
The driver SHALL pass every TCK, messaging TCK and chaos TCK case for the capabilities it declares, against a real cluster of the oldest and newest supported Kafka, in ZooKeeper mode on the oldest (Kafka 2.1) and KRaft on the newest, and SHALL prove share-group dead-lettering against a cluster that supports it. The chaos cases SHALL kill a partition's leader mid-flight, cut the network to it, and check that at least once loses no acknowledged record with three replicas and two in sync required.

#### Scenario: A leader is killed mid-flight
- **WHEN** the leader of a partition is killed while an at-least-once sender and processor are running
- **THEN** every record the sender confirmed is handled at least once, and the duplicates stay within the stated contract

#### Scenario: The oldest supported cluster
- **WHEN** the TCK runs against Kafka 2.1 in ZooKeeper mode
- **THEN** every case for the capabilities the driver declares there passes, and the gaps are declared unavailable with their reasons

### Requirement: What a cluster lacks is declared, never emulated
The driver SHALL declare each feature the cluster lacks unavailable with its reason, its cause and, where an operator can provide it, the remedy: the KRaft quorum, consumer-protocol groups, share groups, streams groups, fenced brokers, eligible leader replicas, the transaction listing, preferred-leader election, reassignment, dynamic broker settings, deleting a group's offsets, removing group members and client quotas. It SHALL NOT emulate a missing feature.

#### Scenario: The quorum on a ZooKeeper cluster
- **WHEN** a consumer checks the quorum capability of a ZooKeeper cluster
- **THEN** it is unavailable, its cause is `MODE`, with the reason that the cluster has no KRaft controller quorum to describe

#### Scenario: Consumer-protocol groups
- **WHEN** a consumer checks consumer-protocol groups on a cluster whose `group.version` is not finalized at 1
- **THEN** they are unavailable, the reason names the level found, and on Kafka 4.x the remedy names the feature upgrade

#### Scenario: Share and streams groups
- **WHEN** a consumer checks share groups and streams groups on a cluster that lacks them
- **THEN** each is unavailable with its own reason

#### Scenario: Fenced brokers and eligible leaders
- **WHEN** a consumer checks fenced brokers on a cluster before Kafka 4.0, and eligible leader replicas on one that has not enabled them
- **THEN** each is unavailable with its reason, and the partitions carry no eligible-leader attributes

## ADDED Requirements

### Requirement: Transacted messaging is declared only where the brokers keep it
The transport SHALL declare the `TRANSACTED` guarantee only when the brokers serve committing consumed offsets inside a transaction under the group's generation (`TxnOffsetCommit` version 3, Kafka 2.5), and SHALL declare it when the table cannot say.

#### Scenario: A Kafka 2.1 cluster
- **WHEN** a consumer reads the guarantees the Kafka transport declares on a Kafka 2.1 cluster
- **THEN** `AT_MOST_ONCE` and `AT_LEAST_ONCE` are declared, `TRANSACTED` is not, and `kafka.transacted-offsets` is unavailable naming Kafka 2.5

### Requirement: A request that needs a missing feature is not sent
The driver SHALL refuse a request that needs a feature the API table says is lacking with `UNIMPLEMENTED` and `UNSUPPORTED_VERSION`, naming the release that has it, before it is sent to a broker.

#### Scenario: A change that needs a newer broker
- **WHEN** a consumer updates a dynamic broker setting on a Kafka 2.1 cluster
- **THEN** the call fails with `UNIMPLEMENTED` and `UNSUPPORTED_VERSION`, naming Kafka 2.3, and nothing was sent to a broker

### Requirement: A refusal leaves nothing half-applied
The driver SHALL check every feature an update needs before it sends the first change, so that a refusal for a missing feature leaves the resource as it was.

#### Scenario: A partition increase and a topic setting in one update
- **WHEN** a consumer updates a topic's partition count and one of its settings on a Kafka 2.1 cluster
- **THEN** the update fails with `UNSUPPORTED_VERSION` naming Kafka 2.3, and the partition count is unchanged

#### Scenario: An election or a reassignment
- **WHEN** a consumer elects a preferred leader or reassigns replicas on a Kafka 2.1 cluster
- **THEN** each fails with `UNSUPPORTED_VERSION` naming the release that has it, whether or not an access snapshot was read first

### Requirement: A feature's presence is read from the API versions every broker serves
The driver SHALL decide the presence of preferred-leader election (Kafka 2.2), dynamic broker settings (2.3), reassignment, group offset deletion and member removal (2.4) and client quotas (2.6) from the API versions the brokers answer, never from a release label or by sending the call. The table SHALL be the intersection over every advertised broker at the lowest version any serves, so a rolling upgrade is assessed at its oldest broker.

#### Scenario: What an assessment says
- **WHEN** a feature is lacking on an answering broker
- **THEN** it is unavailable with the cause `VERSION`, the release that has it and an upgrade remedy; a feature every answering broker serves is unknown, not available, while a broker has not answered

#### Scenario: A Kafka 2.1 cluster lacks election, settings and reassignment
- **WHEN** a consumer reads the access snapshot of a Kafka 2.1 cluster
- **THEN** preferred election, broker setting changes, reassignment, offset deletion, member removal and client quotas are unavailable with cause `VERSION`, each naming the release that has it, and the transaction listing names Kafka 3.0

#### Scenario: A rolling upgrade
- **WHEN** one broker of a cluster serves `IncrementalAlterConfigs` and another does not
- **THEN** changing a dynamic broker setting is unavailable

#### Scenario: A broker that does not answer
- **WHEN** every broker that answered serves a feature and one broker did not answer
- **THEN** the feature is unknown, and its reason says how many brokers answered

#### Scenario: A garbled answer
- **WHEN** a broker answers the API version request with a response that is not one, or one larger than the limit
- **THEN** it counts as a broker that did not answer, and nothing is read beyond the limit

### Requirement: A topic created without sizes takes the broker's own defaults
A topic created without a partition count or a replication factor SHALL take the broker's `num.partitions` and `default.replication.factor`. Where the brokers cannot be told to use their defaults (`CreateTopics` before version 4, Kafka before 2.4), the driver SHALL read those two settings from a broker and send them explicitly, and SHALL refuse with `FAILED_PRECONDITION` when they cannot be read.

#### Scenario: A Kafka 2.1 cluster
- **WHEN** a consumer creates a topic that names neither partitions nor replicas on a Kafka 2.1 cluster
- **THEN** the topic is created with the partition count and replication factor the broker is configured with

### Requirement: The module holds nothing that talks to ZooKeeper
The Kafka module SHALL have no ZooKeeper client, dependency or endpoint, and the build SHALL fail if one is added. A test MAY start a ZooKeeper-mode cluster and SHALL reach it through the Admin API only.

#### Scenario: A ZooKeeper dependency
- **WHEN** a ZooKeeper artifact is added to the module's dependencies, directly or transitively
- **THEN** the build fails on the Enforcer rule

### Requirement: A topic without an id is told apart by its replicas
A topic on a broker before Kafka 2.8, which reports no topic id, SHALL carry no topic id attribute, and the etag of an operation on it SHALL include its replica assignment, so that a topic deleted and created again under its name is not mistaken for the old one.

#### Scenario: A topic on a broker without topic ids
- **WHEN** a consumer reads a topic from a Kafka 2.1 cluster
- **THEN** it has no `kafka.topic_id` attribute, and its delete etag changes when its replicas move
