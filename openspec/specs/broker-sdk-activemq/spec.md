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

### Requirement: The declared nodes are one shared-store group
The driver SHALL treat the declared nodes as one shared-store group. It SHALL dial the node that served last and
then the others in declared order, SHALL name the node that completed the handshake as `LinkEvent.servedBy`, and
SHALL report each node's outcome in a `Partial`. It SHALL recover a lost link itself, without the client's
failover transport, and SHALL fail `FAILED_PRECONDITION` when two nodes serve at once.

#### Scenario: The standby cannot be reached
- **WHEN** the standby of a pair opens no transport because the primary holds the lock
- **THEN** the driver serves from the primary, and the standby's outcome is `UNAVAILABLE` in the `Partial`

#### Scenario: The serving node is killed
- **WHEN** the serving node of a pair is killed while a receiver is open
- **THEN** the link recovers on the successor and its `LinkEvent.servedBy` names the successor

#### Scenario: Nothing acknowledged is lost
- **WHEN** the serving node is killed while messages are being sent and received at least once
- **THEN** every message acknowledged before the kill or confirmed as sent is received after recovery

#### Scenario: Two nodes serve at once
- **WHEN** two declared nodes both accept OpenWire connections as masters
- **THEN** the call fails `FAILED_PRECONDITION`, naming both nodes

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
