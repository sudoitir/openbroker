## Purpose

Defines the Apache ActiveMQ Artemis driver: how it maps Artemis onto the SDK's vocabulary, which channels it uses, and what it offers beyond the shared API.

## Requirements

### Requirement: Artemis is a driver of the SDK
- All Artemis-specific transport code (Jolokia, the Core protocol client, MBean names, notifications, relay and broker.xml remedy snippets) SHALL live in `openbroker-artemis`.
- No consumer module SHALL import the Artemis client or Jolokia types; build-time architecture tests SHALL enforce this.
- Artemis-only management SHALL be reached through `unwrap(ArtemisManagement.class)`.

#### Scenario: A feature needs an Artemis-only function
- **WHEN** a consumer needs broker.xml settings, reset counters or message expiry
- **THEN** it reaches them through `unwrap(ArtemisManagement.class)`, and the neutral facets do not offer them

### Requirement: Moving behind the SDK changes no behaviour
For every management and operator operation a consumer previously performed on Artemis directly, the requests sent through the driver SHALL match the transcripts recorded before the move:
- the same bodies, normalized headers and number of requests per node;
- the same permits and costs per node;
- the same Core session and consumer settings for operator calls (browse and send).

This covers every integration test of the consumer, not a sample. The transport's Core settings follow the `broker-sdk-messaging` capability instead.

#### Scenario: Scrape load is unchanged
- **WHEN** a scrape cycle runs against a node
- **THEN** it sends the same requests, with the same permits, as before

#### Scenario: The relay keeps its guarantees
- **WHEN** a transfer is killed mid-batch, or between its two commits
- **THEN** no message is lost or duplicated, as before

### Requirement: The Artemis driver passes the TCK on the supported range
The Artemis driver SHALL pass every TCK case for the capabilities it declares, including the messaging and chaos suites, against the oldest and the newest supported Artemis versions. The chaos suite SHALL run against a broker behind a network proxy and a shared-store primary and backup pair.

#### Scenario: CI runs the TCK
- **WHEN** the driver's integration tests run
- **THEN** every declared capability's TCK cases pass on both versions

#### Scenario: CI runs the chaos suite
- **WHEN** the chaos job runs on both versions
- **THEN** the broker kill, partition and failover cases pass

### Requirement: Artemis filters cannot be escaped
The driver SHALL parse every Core filter with Artemis's selector grammar, and SHALL refuse a filter that is not one complete expression before composing it with any bound.

#### Scenario: A crafted filter
- **WHEN** a selection by filter carries `a=1) OR (1=1` and a production-time bound
- **THEN** it is refused with `INVALID_FILTER`

### Requirement: The Artemis driver implements the messaging client
The driver SHALL declare at most once, at least once and transacted; deduplication through `_AMQ_DUPL_ID` with the address's id cache as the window; group and subscription ordering; byte-bounded prefetch; release settlement across the receiver for a pull receiver; joined transactions; failover within an HA group; and client enforcement of managed retries. It SHALL map:
- a delayed release to a scheduled copy on the same queue, confirmed before the original is acknowledged;
- a rejection to a copy on the dead-letter destination carrying the original address, queue and id, confirmed before the original is acknowledged, or to an acknowledgement where the address has no dead-letter address;
- the system retry policy to a counted rollback under the address settings.
It SHALL refuse a managed policy whose attempts exceed the address's maximum delivery attempts with `FAILED_PRECONDITION` and a broker.xml remedy.

#### Scenario: A rejection dead-letters at once
- **WHEN** a consumer rejects a message on a queue whose address has a dead-letter address
- **THEN** the message is in the dead-letter queue with its original address and queue, and is not delivered again

#### Scenario: A partition is declared unimplemented
- **WHEN** a consumer asks for partition ordering
- **THEN** the call fails with `UNIMPLEMENTED`

### Requirement: Artemis reports an address's delivery modes
The driver SHALL read an address's routing types in every shape the broker returns them (a JSON array in a string, or an array), SHALL expose them as the comma-separated raw attribute, and SHALL report anycast as point to point and multicast as publish-subscribe.

#### Scenario: A listed address
- **WHEN** a consumer lists addresses on a real broker
- **THEN** an anycast address reports point-to-point delivery

### Requirement: A move keeps to its maximum
The driver SHALL move the first messages of a queue, all or those that match a filter, up to a maximum, on one node. It SHALL NOT
move more than the maximum, nor a scheduled message. Before it takes a message it SHALL refuse a target that can lose what
is moved to it: a full policy of `DROP` or `FAIL`, a ring or last-value queue, a disabled queue, or a purge-on-no-consumers queue
without a consumer. A maximum for any other action SHALL be refused with `UNIMPLEMENTED`.

#### Scenario: Fewer ready messages than the maximum
- **WHEN** five messages are to be moved from a queue with three ready and four scheduled ones
- **THEN** three are moved, the move ends with `SOURCE_EMPTY`, and the four stay scheduled

#### Scenario: The broker does not answer
- **WHEN** the answer to one round of a move is lost
- **THEN** the messages of that round are counted as unknown, not as moved or left

### Requirement: No message is sent to where it can be lost
The driver SHALL refuse a move, a copy, a dead-lettering or a retry, with a maximum or without and also of messages chosen by id,
when a queue that the messages go to can lose them, before any message is taken. It SHALL refuse a dead-lettering when there is no
dead-letter address, no queue on it that is sure to take and keep every message, or an exclusive divert on it. It SHALL refuse a retry when a
queue that the messages came from is on another address by now, or has an exclusive divert before it.

#### Scenario: The target drops messages when it is full
- **WHEN** all messages of a queue are moved to one whose address is full with the policy `DROP`
- **THEN** the move is refused with `DESTINATION_FULL`, and the messages are still in their queue

#### Scenario: Every dead-letter queue has a filter
- **WHEN** the messages of a queue are dead-lettered to an address whose queues all have a filter
- **THEN** the action is refused, and the messages are still in their queue

#### Scenario: The dead-letter queue to create is on another address
- **WHEN** the broker creates dead-letter queues, and a queue with that name is on an address other than the dead-letter address
- **THEN** the action is refused, and the messages are still in their queue

#### Scenario: One of several dead-letter queues is unsafe
- **WHEN** one multicast queue without a filter keeps every message, and another one is disabled
- **THEN** the messages are dead-lettered, and the preview names the disabled queue

#### Scenario: A chosen message is far back in the queue
- **WHEN** message 250 of 300 came from an unsafe queue and is retried by id
- **THEN** the retry is refused, and the message stays

### Requirement: A retry names the messages it leaves in place
The driver SHALL NOT count a message as retried that the broker left where it was, because its queue is gone or it has no origin. It
SHALL list such messages as not done, name the missing queues, and retry the others.

#### Scenario: A whole retry with a deleted queue among the origins
- **WHEN** a dead-letter queue holds four messages from a queue that exists and five from one that was deleted
- **THEN** the outcome is four done and `PARTIAL`, with the five listed as not done

### Requirement: A by-id action reports each id the broker did not act on

A by-id move, copy, delete, retry or dead-letter SHALL count an id as done only when the broker answers `true` for it.
An id the broker answers `false` for SHALL be listed in the outcome's not-done messages, and the not-done reason SHALL
name the action and why the broker may have declined (for a retry: it no longer holds the message, or the message
carries no original address). A refusal whose error text is empty SHALL name the HTTP status instead.

#### Scenario: Retrying a message with no original address

- **WHEN** two messages are retried by id and the broker answers `true` for one and `false` for the other
- **THEN** the outcome is one done, the other id is listed as not done, and the reason says the broker did not retry it

#### Scenario: The answer to a batch is lost

- **WHEN** the answer to the second of three batches never comes
- **THEN** its messages are counted as unknown, and only those of the third are listed as not done

#### Scenario: Every id declined

- **WHEN** every id of a retry is answered `false`
- **THEN** the outcome is zero done with every id listed as not done and a reason, and no exception is thrown

#### Scenario: An empty refusal

- **WHEN** the agent refuses a by-id operation with status 500 and an empty error text
- **THEN** the failure's message names status 500
