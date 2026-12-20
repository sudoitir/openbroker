## REMOVED Requirements

### Requirement: The declared nodes are one shared-store group

**Reason**: A connection may now be a network of brokers. Store groups replace the single shared-store group, so two
serving nodes fail only inside one group.

**Migration**: Declare each shared-store pair with the connection option `activemq.store_groups`
(`primary,standby`). Dial order, `LinkEvent.servedBy`, link recovery and the two-serving failure now hold per group:
see "A store group dials and recovers within itself" and "At most one node of a store group serves".

## ADDED Requirements

### Requirement: The connection option declares store groups

The driver SHALL accept the option `activemq.store_groups`: groups separated by `;`, the node ids of a group
separated by `,`, whitespace and empty groups ignored. A declared node in no group SHALL be a group of its own. An
option that names an undeclared node, or puts a node in two groups, SHALL be refused `INVALID_ARGUMENT`, request not
sent, naming the node.

#### Scenario: No option

- **WHEN** a connection declares broker-a and broker-b and no `activemq.store_groups`
- **THEN** each node is a group of its own

#### Scenario: The option names an unknown node

- **WHEN** `activemq.store_groups=a1,x` and no node x is declared
- **THEN** connecting fails `INVALID_ARGUMENT`, request not sent, naming x

#### Scenario: A node in two groups

- **WHEN** `activemq.store_groups=a,b;b,c`
- **THEN** connecting fails `INVALID_ARGUMENT`, request not sent, naming b

### Requirement: Each store group is one member

Each group SHALL be one `ClusterMember` whose replicas are its nodes' OpenWire endpoints, named by its node id when it
has one node and by its node ids in declared order joined with `+` otherwise. Each node's `Membership.group` SHALL
name its group.

#### Scenario: Two independent brokers

- **WHEN** broker-a and broker-b are declared with no option
- **THEN** `members` returns two members named broker-a and broker-b

#### Scenario: A network of two pairs

- **WHEN** a1, a2, b1, b2 are declared with `activemq.store_groups=a1,a2;b1,b2`
- **THEN** `members` returns `a1+a2` and `b1+b2`, each with two replicas

### Requirement: At most one node of a store group serves

Two serving nodes of one group SHALL fail `FAILED_PRECONDITION`, naming both nodes and the group. Serving nodes of
different groups SHALL NOT fail.

#### Scenario: Two independent brokers both serve

- **WHEN** broker-a and broker-b are their own groups and both serve
- **THEN** `describe` returns both as `ACTIVE` and nothing fails

#### Scenario: Both nodes of a pair serve

- **WHEN** a1 and a2 are one group and both accept OpenWire connections as masters
- **THEN** the call fails `FAILED_PRECONDITION`, naming a1 and a2

### Requirement: A store group dials and recovers within itself

Within a group the driver SHALL dial the node that served last in that group and then the others in declared order,
SHALL name the node that completed the handshake as `LinkEvent.servedBy`, SHALL recover a lost link on the group's
successor without the client's failover transport, and SHALL report each node's outcome in a `Partial`.

#### Scenario: The standby cannot be reached

- **WHEN** the standby of a declared pair opens no transport because the primary holds the lock
- **THEN** the driver serves from the primary, and the standby's outcome is `UNAVAILABLE` in the `Partial`

#### Scenario: The serving node of a pair is killed

- **WHEN** the serving node of a declared pair is killed while a receiver is open
- **THEN** the link recovers on the pair's successor and its `LinkEvent.servedBy` names the successor

#### Scenario: Nothing acknowledged is lost

- **WHEN** the serving node of a pair is killed while messages are being sent and received at least once
- **THEN** every message acknowledged before the kill or confirmed as sent is received after recovery

### Requirement: A node-scoped call runs on its store group

A call scoped to a node SHALL run on the live node of that node's group, and SHALL NOT call a node of another group.

#### Scenario: A queue on the second broker

- **WHEN** a caller purges `orders.b` scoped to broker-b on a two-broker network
- **THEN** the purge runs on broker-b and broker-a is not called

### Requirement: A whole-cluster read covers every store group

On a connection of more than one group, a whole-cluster listing SHALL read the live node of every group and return
every row placed on the node that holds it, with each node's outcome. A group with no live node SHALL be `FAILED`
for its nodes, and the other groups' rows SHALL still be returned.

#### Scenario: Listing a network

- **WHEN** broker-a holds `orders.a`, broker-b holds `orders.b`, and queues are listed for the whole cluster
- **THEN** the page holds both, each placed on its broker, and both nodes are `APPLIED`

#### Scenario: One broker down

- **WHEN** broker-b does not answer and queues are listed for the whole cluster
- **THEN** broker-a's queues are returned and broker-b's outcome is `FAILED` with its reason

### Requirement: A whole-cluster write covers every store group

On a connection of more than one group, a whole-cluster operation SHALL run on every group with one outcome per node,
its preview SHALL sum the groups' estimates, and the estimate SHALL be exact only when every group answered.

#### Scenario: Deleting a queue held on both brokers

- **WHEN** `orders` exists on broker-a and broker-b and a caller deletes it for the whole cluster
- **THEN** both brokers delete it and the outcome names both nodes

### Requirement: Browse and message actions on a network name one node

On a connection of more than one group, a whole-cluster browse or by-id or by-selector message action SHALL be refused
`INVALID_ARGUMENT`, request not sent, asking for one node; a whole-cluster send SHALL go to one live node. On a
connection of one group the whole-cluster scope SHALL work as before.

#### Scenario: Browse without a node

- **WHEN** a caller browses a queue with the whole-cluster scope on a two-broker network
- **THEN** the call fails `INVALID_ARGUMENT`, request not sent, and asks for one node

#### Scenario: A single pair is unchanged

- **WHEN** a connection is one declared pair and a caller browses with the whole-cluster scope
- **THEN** the browse reads the pair's serving node

### Requirement: Network bridges are listed as links

The driver SHALL list each live bridge of a broker's network connectors, read through Jolokia, as a resource of kind
`activemq.network_bridge` (class `ROUTE`, list only) named by the remote broker and placed on the node holding it,
with route class `LINK`, a remote target naming the remote broker, the connector's name and its duplex flag. A
connector whose peer is down SHALL yield no row.

#### Scenario: A duplex connector between two brokers

- **WHEN** broker-a has a duplex network connector to broker-b and both serve
- **THEN** broker-a lists a bridge whose target names broker-b, and broker-b lists one whose target names broker-a with the duplex flag true

#### Scenario: The peer is down

- **WHEN** broker-b is stopped
- **THEN** broker-a lists no bridge to broker-b

### Requirement: A dead-letter queue is recognised by its default name

A queue SHALL be a dead-letter queue when the broker reports it as one, when it is named `ActiveMQ.DLQ`, or when its
name starts with `ActiveMQ.DLQ.`. Listings SHALL flag it with `activemq.dead_letter` and a retry from it SHALL be
accepted; a retry on any other queue SHALL fail `FAILED_PRECONDITION`, request not sent.

#### Scenario: The shared dead-letter queue made before anything died

- **WHEN** `ActiveMQ.DLQ` was created by a client and the broker reports `DLQ=false`
- **THEN** the listing flags it as a dead-letter queue and a retry from it is sent

#### Scenario: An individual dead-letter queue

- **WHEN** a queue is named `ActiveMQ.DLQ.Queue.orders`
- **THEN** it is flagged as a dead-letter queue

#### Scenario: An ordinary queue

- **WHEN** a caller retries messages on `rd.compat.dlqtest`, which the broker does not flag and whose name matches neither rule
- **THEN** the call fails `FAILED_PRECONDITION`, and no message moves
