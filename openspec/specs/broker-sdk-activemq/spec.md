# broker-sdk-activemq Specification

## Purpose

How the SDK manages and moves messages on Apache ActiveMQ Classic 5.18 and 6.x: management through Jolokia, messages over OpenWire, a declared shared-store group of nodes, a bounded browse window, and the security and honesty rules every driver keeps.

## Requirements

### Requirement: ActiveMQ Classic is a driver of the SDK
The SDK SHALL offer an ActiveMQ Classic driver, system id `activemq`, found through `ServiceLoader` and supported
from version 5.18.0. A capability or verb the driver does not declare SHALL fail `UNIMPLEMENTED`, request not
sent.

#### Scenario: The driver is found
- **WHEN** `openbroker-activemq` is on the class path and the drivers are listed
- **THEN** a driver with system id `activemq` and name "Apache ActiveMQ Classic" is among them

#### Scenario: An undeclared capability
- **WHEN** a caller asks the driver to send a message for delivery at a later time
- **THEN** the call fails `UNIMPLEMENTED` with reason `NOT_SUPPORTED`, and nothing is sent to the broker

### Requirement: Management goes through Jolokia only
The driver SHALL read and change a broker only through its Jolokia agent over HTTP. Every request SHALL carry an
`Origin` header, SHALL NOT follow a redirect, and SHALL refuse an answer larger than the driver's bound.

#### Scenario: An Origin is sent
- **WHEN** the driver sends a Jolokia request
- **THEN** the request carries an `Origin` header naming the endpoint's own scheme, host and port

#### Scenario: A redirect is refused
- **WHEN** the Jolokia endpoint answers with a redirect
- **THEN** the call fails without following it, and no credential is sent to the redirect's target

#### Scenario: An oversized answer is refused
- **WHEN** a Jolokia answer is larger than the driver's bound
- **THEN** the call fails with reason `RESPONSE_TOO_LARGE`

### Requirement: A locked or absent management endpoint is assessed, and messaging still works
The driver SHALL connect with only OpenWire endpoints. When no Jolokia endpoint is declared, or it is bound to the
broker's local host, refuses the account as not an administrator, or refuses the request's origin, the driver SHALL
assess management as `UNAVAILABLE` with a reason and the remedy for that cause, and SHALL still send, receive and
browse over OpenWire.

#### Scenario: No management endpoint
- **WHEN** a connection declares only OpenWire endpoints
- **THEN** `connect` succeeds and the management capabilities are `UNAVAILABLE` with a remedy that names the
  Jolokia endpoint to add

#### Scenario: The console is bound to the local host
- **WHEN** the declared Jolokia endpoint cannot be reached because the console listens only on the broker's loopback
- **THEN** management is `UNAVAILABLE` with the remedy that opens the console's host and allowed addresses

#### Scenario: A non-admin account
- **WHEN** Jolokia answers 403 because the account is not in the administrators' group
- **THEN** management is `UNAVAILABLE` with the remedy that adds the account to that group

#### Scenario: The origin is refused
- **WHEN** Jolokia refuses the request because its origin is not in the allowed list
- **THEN** management is `UNAVAILABLE` with the remedy that adds the origin to `jolokia-access.xml`

#### Scenario: Messaging with management down
- **WHEN** management is unavailable for any of these causes
- **THEN** a message sent to a queue is received from it, and browsing the queue returns it

### Requirement: Browse reads a bounded window
The driver SHALL browse a queue through an OpenWire queue browser from its head until the broker ends the browse,
and SHALL NOT consume. When the broker ended the browse before the queue's end, the page SHALL carry a
`BrowseBound` with the reason and the remedy.

#### Scenario: A queue deeper than the window
- **WHEN** a queue holds more messages than the broker's browse window
- **THEN** the page holds the window's messages, says it was bounded with the `maxBrowsePageSize` remedy, and
  its total of all messages is exact

#### Scenario: A filter beyond the window
- **WHEN** a filtered browse runs on a queue deeper than the window
- **THEN** the matching total is `Count.Unavailable` with a reason that names the window

#### Scenario: A small queue has no bound
- **WHEN** a queue holds fewer messages than the window and management can read its size
- **THEN** the page holds every message and carries no bound

### Requirement: Browse totals say what management can tell
When management can read a queue's size, the total of all messages SHALL be exact, and the total of matching
messages SHALL be exact only when the browse window covered the queue. When it cannot, both totals SHALL be
`Count.Unavailable` with the reason, and a page that the broker ended SHALL carry a `BrowseBound` saying that the
window could not be checked against the queue.

#### Scenario: Browse with management down
- **WHEN** a queue is browsed while management cannot read its size
- **THEN** the page holds the messages the broker returned, its totals are `Count.Unavailable` with the reason, and
  its bound says the window could not be checked

### Requirement: Message actions report each message
Moving, copying, deleting and retrying messages by id SHALL report every message that was not acted on. Retrying on
a queue that is not a dead-letter queue SHALL fail `FAILED_PRECONDITION`, request not sent.

#### Scenario: One of three ids is gone
- **WHEN** three messages are moved by id and one of them was already consumed
- **THEN** the outcome reports two done and lists the missing message as not done, with a reason

#### Scenario: Retry on an ordinary queue
- **WHEN** a caller retries messages on a queue whose broker says it is not a dead-letter queue
- **THEN** the call fails `FAILED_PRECONDITION`, and no message moves

### Requirement: Bodies are never deserialized
The driver SHALL NOT deserialize a message body with Java serialization. An object message SHALL be returned as
opaque bytes, and sending an object body SHALL be refused.

#### Scenario: An object message is browsed
- **WHEN** a queue holds an object message and it is browsed
- **THEN** its body is returned as bytes of type `application/x-java-serialized-object`, and no class is loaded

#### Scenario: An object send is refused
- **WHEN** a caller sends a message marked as an object message
- **THEN** the send fails `INVALID_ARGUMENT`, and nothing is sent

### Requirement: Names and addresses cannot inject
The driver SHALL refuse a destination name containing `,`, `?` or `://`, an OpenWire address that is not
`tcp://host:port` or `ssl://host:port` without a query, and a filter that does not parse, each with
`INVALID_ARGUMENT` before any call is sent.

#### Scenario: A composite name
- **WHEN** a caller sends to a queue named `a,b`
- **THEN** the call fails `INVALID_ARGUMENT`, and nothing is sent

#### Scenario: A failover address
- **WHEN** a node declares the OpenWire address `failover:(tcp://a:61616)`
- **THEN** `connect` fails `INVALID_ARGUMENT`, request not sent

#### Scenario: A crafted selector
- **WHEN** a browse filter is not one complete selector expression
- **THEN** the call fails `INVALID_ARGUMENT` with reason `INVALID_FILTER`, and nothing is sent

### Requirement: TLS is verified and secrets are withheld
The driver SHALL verify the broker's host name on every TLS connection unless the TLS material turns verification
off, and SHALL have no way to trust every certificate. A password or token SHALL NOT appear in a log line, an
exception or a `toString()`.

#### Scenario: A host name mismatch
- **WHEN** the broker's certificate does not name the host the driver dialled
- **THEN** the connection fails with reason `TLS_HANDSHAKE_FAILED`

#### Scenario: Verification off only by the setting
- **WHEN** the TLS material sets host name verification off
- **THEN** the same connection succeeds

#### Scenario: A wrong password is not shown
- **WHEN** a connection is refused for a wrong password
- **THEN** the exception names the account and the reason, and the password appears in no message, log line or
  `toString()`

### Requirement: Redelivery is the client's
The driver SHALL declare `SystemRetry.NONE` for queues, so the default retry SHALL resolve to managed retries in
the client, and an explicit system retry SHALL fail `UNIMPLEMENTED`.

#### Scenario: The default retry
- **WHEN** a processor opens on a queue with the default retry policy
- **THEN** `Processor.retry()` says the retries are managed

#### Scenario: An explicit system retry
- **WHEN** a processor asks for system retries on a queue
- **THEN** it fails `UNIMPLEMENTED`, request not sent

### Requirement: A topic send with no subscriber succeeds
The driver SHALL complete a send to a topic that has no subscriber, and SHALL NOT report it as not routed.

#### Scenario: No subscriber
- **WHEN** a message is sent to a topic nobody subscribes to
- **THEN** the send succeeds

### Requirement: The ActiveMQ Classic driver passes the TCK
The driver SHALL pass every TCK case for the capabilities it declares, the messaging TCK and the chaos TCK, against
real brokers of the oldest and newest supported images.

#### Scenario: CI runs the TCK
- **WHEN** the driver's integration tests run on `apache/activemq:5.18.7` and `apache/activemq:6.4.0`
- **THEN** every declared capability's TCK, messaging TCK and chaos cases pass

### Requirement: A node reports its memory, store and temporary store load
The driver SHALL describe each node with the memory limit and memory used, the store quota and store used, and the
temporary store limit and temporary store used that the broker MBean reports. Used bytes SHALL be the limit times
the reported whole percentage, as an estimate. A limit of zero or less SHALL leave both keys of that pair out. The
temporary store SHALL be reported under the driver's own keys, `activemq.node.temp_store.used` and
`activemq.node.temp_store.limit`.

#### Scenario: A node near its store quota
- **WHEN** a node reports a store limit of 2,000,000 bytes and 91 percent of it used
- **THEN** its description holds a store limit of 2,000,000 bytes, exact, and store used of 1,820,000 bytes, as an estimate

#### Scenario: No temporary store limit
- **WHEN** a node reports a temporary store limit of zero
- **THEN** neither temporary store key is in its description

### Requirement: A queue reports its flow control, memory limit and browse page size
The driver SHALL set `activemq.producer_flow_control`, `activemq.memory_limit_bytes` and
`activemq.max_browse_page_size` on each `activemq.queue` from the queue MBean's `ProducerFlowControl`,
`MemoryLimit` and `MaxBrowsePageSize`. An attribute the broker does not report SHALL be absent, never zero.

#### Scenario: A queue with a policy
- **WHEN** a queue's MBean reports flow control on, a memory limit of 1,048,576 and a browse page size of 400
- **THEN** its attributes hold `true`, 1048576 and 400

#### Scenario: A broker that omits an attribute
- **WHEN** a queue's MBean reports no `MaxBrowsePageSize`
- **THEN** the queue has no `activemq.max_browse_page_size` attribute

### Requirement: A browse bound uses the browse page size the broker reports
When management reports a queue's browse page size, the driver SHALL use it as the window in a browse bound and SHALL
NOT browse again to infer it.

#### Scenario: A browse bound with a known window
- **WHEN** a browse ends with 400 of 1,000 messages and the queue's browse page size is read as 400
- **THEN** the bound names a window of 400 and the driver does not browse again to measure it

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
`activemq.network-bridge` (class `ROUTE`, list only) named by its network connector and the remote broker, so that two connectors to one
broker are two bridges, and placed on the node holding it,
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
