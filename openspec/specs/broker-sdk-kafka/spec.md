# broker-sdk-kafka Specification

## Purpose
Defines the Apache Kafka driver: how Kafka's topics, partitions and groups map onto the SDK's resource model, how its destructive operations state their reach, how the messaging client runs on consumer groups and share groups, and how the driver proves it against the TCK.

## Requirements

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

### Requirement: Kafka is modelled honestly
The driver SHALL map a topic to a destination, a partition to a partition, a group to a consumer group with its type (classic, consumer, share or streams) and state, a classic, consumer or share group on a topic to a subscription, an ACL to an access rule and a transactional id to a transaction. A streams group, and a classic group run by Kafka Streams, SHALL be read-only with no subscription. A topic's configuration SHALL be its config attributes. Every kind SHALL carry Kafka's own label.

#### Scenario: Native labels
- **WHEN** a consumer lists the driver's kinds
- **THEN** each kind carries Kafka's label, for example "Topic", "Group" and "Group on topic"

#### Scenario: A streams group is read-only
- **WHEN** a consumer lists the groups of a cluster that runs a Kafka Streams application
- **THEN** the streams group is listed with its type and state, offers no subscription, and purge and seek are unavailable on it with the reason that its offsets belong to the application

#### Scenario: A classic group is a subscription
- **WHEN** a consumer lists the groups of a cluster that has a classic group made by an ordinary consumer
- **THEN** the group offers a subscription on each topic it has an offset on

### Requirement: A subscription's backlog is its lag, as an estimate
A subscription's backlog SHALL be reported as an estimate with a per-partition breakdown. For a consumer group it SHALL be the partition's end offset minus the committed offset, and the estimate's reason SHALL say that transaction markers and compaction can make it overcount. For a share group it SHALL be the records not yet acknowledged.

#### Scenario: Lag is shown per partition
- **WHEN** a group lags on a topic with six partitions
- **THEN** the subscription's backlog is the summed lag, marked as an estimate, with each partition's share

#### Scenario: A partition with no committed offset
- **WHEN** a group has never committed on one partition of a topic it reads
- **THEN** that partition's lag is reported as unavailable with the reason, and the total is still marked as an estimate

### Requirement: Purge and seek reach one empty group
Purging a consumer, classic or share group's subscription SHALL move its committed offsets to the end of each partition; seeking SHALL move them to the earliest, the latest, a time or a given offset. Either SHALL affect only that group and run only while it has no active members and is not rebalancing. A preview SHALL name the members; a run against a group with members or in a rebalance SHALL fail with `FAILED_PRECONDITION`, changing no offset. Both SHALL run against their preview's etag.

#### Scenario: Purging an active group
- **WHEN** an operator purges a subscription whose group has two running members
- **THEN** the preview names both members, the run fails with `FAILED_PRECONDITION`, and no offset changes

#### Scenario: Purging an empty classic group
- **WHEN** an operator purges the subscription of an empty classic group
- **THEN** the group's committed offsets move to the end of each partition, and no other group changes

#### Scenario: A group that is rebalancing
- **WHEN** an operator purges a subscription whose group has no members but is in a rebalance
- **THEN** the run fails with `FAILED_PRECONDITION`, the reason says the group is rebalancing and to try again once it settles, and no offset changes

#### Scenario: Seeking to a time
- **WHEN** an operator seeks an empty group's subscription to a time
- **THEN** each partition's committed offset becomes the first offset at or after that time, or the end where none is

### Requirement: Share-group subscriptions reset through the broker
Purging and seeking a share-group subscription SHALL move the share group's start offsets in the same ways and under the same rule: only while the group has no active members, named in the preview, against the preview's etag.

#### Scenario: Purging a share group
- **WHEN** an operator purges an empty share group's subscription
- **THEN** its start offset on each partition moves to the end, and no other group changes

### Requirement: Truncate states every group it affects
Truncating a topic or a partition SHALL delete records before a position for every group. Its preview SHALL name every group that loses unread records, with how many, and the run SHALL use the preview's etag. A topic whose cleanup policy is compaction without deletion SHALL be refused in preview with `FAILED_PRECONDITION`.

#### Scenario: Truncate warns about other groups
- **WHEN** an operator previews truncating a topic that three groups read
- **THEN** the preview says the data is removed for all three groups and how many unread records each loses

#### Scenario: Truncating a compacted topic
- **WHEN** an operator previews truncating a topic whose only cleanup policy is compaction
- **THEN** the preview fails with `FAILED_PRECONDITION`, naming the cleanup policy

### Requirement: Browsing never changes a group
Browsing SHALL read a topic by partition from an offset or a time, without joining a group or committing an offset. A browse SHALL be bounded by count and bytes. Over a read-committed subscription, it SHALL show only committed records.

#### Scenario: Browsing from a time
- **WHEN** an operator browses partition 2 of a topic from a time
- **THEN** the records from the first offset at or after that time are returned, and no group's offsets or membership change

### Requirement: Consumer groups settle by offset
A processor on a consumer-group subscription SHALL settle each record independently and commit a partition's offset only to the record after the highest contiguous settled record, never past an unsettled one. It SHALL use the consumer protocol where the cluster has it and Kafka's classic protocol where it does not. Ordering per partition and per key SHALL be supported; ordering of the whole subscription only on a single-partition topic, else `UNIMPLEMENTED`.

#### Scenario: Out-of-order settlement
- **WHEN** a processor with four lanes settles records 5, 7 and 6 of one partition in that order
- **THEN** the committed offset is at most 6 after record 5, and 8 only after record 6 settles

#### Scenario: Ordered per key
- **WHEN** a processor ordered per group handles interleaved keys of one partition in four lanes
- **THEN** each key's records are handled in offset order, one at a time, and different keys run concurrently

#### Scenario: A cluster without the consumer protocol
- **WHEN** a processor opens a subscription on a Kafka 3.x cluster
- **THEN** it joins with the classic group protocol and settles by offset as on any other cluster

### Requirement: Rebalances follow the loss and duplicate contract
On a cooperative rebalance, the driver SHALL let handlers of revoked partitions finish within the processor's grace time, commit what they settled, and hand the rest back uncounted. When partitions are lost without revocation, settling a record of a lost partition SHALL fail with `DELIVERY_STALE`, and the record SHALL be delivered again to the partition's new owner.

#### Scenario: A member joins
- **WHEN** a second processor joins a group while the first is handling records of a partition that moves
- **THEN** the first finishes or hands back those records, the second resumes at the committed offset, no record before it is handled again, and only records settled after the first unsettled one may be delivered again

#### Scenario: A member is cut off
- **WHEN** a processor's network is cut past the session timeout while records are in flight
- **THEN** its later settles fail with `DELIVERY_STALE`, and the new owner receives those records

### Requirement: Grace fits inside the rebalance timeout
A processor's grace time SHALL be shorter than the group's rebalance timeout, and a longer one SHALL be refused at open with `INVALID_ARGUMENT`.

#### Scenario: A grace time longer than the rebalance timeout
- **WHEN** a processor opens with a grace time longer than the group's rebalance timeout
- **THEN** it is refused with `INVALID_ARGUMENT`, naming both durations

### Requirement: Kafka's guarantees are declared
The driver SHALL declare at most once (offsets committed before a record is handed over), at least once (every send acknowledged by all in-sync replicas, offsets committed after settlement) and transacted (records sent and offsets committed in one Kafka transaction, reading only committed records). It SHALL declare joined transactions, so that a transacted processor's sends and settled offsets commit together.

#### Scenario: Consume, transform, produce
- **WHEN** a transacted processor sends a transformed record for each record it receives and the transaction is aborted
- **THEN** neither the sends are visible to read-committed readers nor the offsets committed, and the records are delivered again

### Requirement: Idempotence has the producer-session scope
The driver SHALL declare idempotent sending with the session scope: the client's own re-sends are deduplicated, and caller-supplied ids are not deduplicated across sessions.

#### Scenario: Idempotence with a caller id
- **WHEN** a sender asks for deduplication by caller id across sessions
- **THEN** it is refused with `UNIMPLEMENTED`, naming the session scope the driver offers

### Requirement: Consumer-group retries are client-enforced
For a consumer group, the driver SHALL declare that the system enforces none of delay, attempts and dead-lettering. The default policy SHALL resolve to a managed policy that retries in place and creates no retry topic. An ordered processor SHALL retry in place, holding its partition and keeping order. An explicitly managed, unordered processor SHALL release a failed record through a retry topic per backoff step, carrying its attempt count and due time, so that the partition keeps moving.

#### Scenario: An unordered retry does not block the partition
- **WHEN** an unordered processor's handler fails once on a record and later records of its partition succeed
- **THEN** the later records are handled and committed while the failed record waits its backoff in the retry topic, then is handled again

### Requirement: A missing retry or dead-letter topic refuses the open
A retry or dead-letter topic that does not exist and that the account may not create SHALL refuse the processor's open with `FAILED_PRECONDITION`, naming the topic and the remedy, before the group is joined.

#### Scenario: A default processor that cannot create its dead-letter topic
- **WHEN** a processor opens with default options on a consumer group, its topic's dead-letter topic does not exist, and the account may not create topics
- **THEN** it is refused with `FAILED_PRECONDITION`, naming the dead-letter topic and how to create it or name another, and no group is joined

### Requirement: Dead letters keep their origin
After the last attempt, or on a rejection, a consumer-group record SHALL be sent to the policy's dead-letter topic with its origin topic, partition, offset, attempt count and reason as headers, before its offset is committed.

#### Scenario: Dead-lettering keeps the origin
- **WHEN** an unordered processor rejects a record from partition 3, offset 120
- **THEN** the dead-letter topic holds the record with headers naming the origin topic, partition 3, offset 120 and the reason, and the group's offset moves past it

### Requirement: Share groups are a queue subscription
On a cluster where share groups are enabled at a production feature level, the driver SHALL offer a share-group subscription kind, declared from the cluster's features at connect. A processor on it SHALL be unordered, SHALL settle each record by accepting, releasing or rejecting it, and SHALL use the broker's delivery count for the system retry policy. It SHALL renew a record's acquisition lock while its handler runs. Any ordering but none SHALL be refused with `UNIMPLEMENTED`.

#### Scenario: Release and redeliver
- **WHEN** a handler releases a share-group record
- **THEN** the record is delivered again, possibly to another member, with its delivery count raised

#### Scenario: A cluster without share groups
- **WHEN** a consumer lists the kinds of a cluster where share groups are not enabled
- **THEN** the share-group subscription kind is unavailable, with the reason and the feature that enables it as the remedy

### Requirement: Share groups dead-letter through the broker
System dead-lettering SHALL be declared only where the cluster's `share.version` feature is at level 2 or higher (Kafka 4.4.0 and later). There, a rejected share-group record, or one past its delivery limit, SHALL go to the group's dead-letter topic. Elsewhere, system dead-lettering SHALL be declared unavailable with the reason and the feature that enables it, and a managed policy SHALL dead-letter by sending the record to its dead-letter topic before rejecting it.

#### Scenario: A record past its delivery limit
- **WHEN** a share-group record is released more times than the group's delivery limit on a cluster with share-group dead-lettering
- **THEN** the broker moves it to the dead-letter topic, and it is not delivered again

#### Scenario: A cluster without share-group dead-lettering
- **WHEN** a processor opens with a managed policy on a share-group subscription of a cluster whose `share.version` is below 2, and a record fails every attempt
- **THEN** system dead-lettering is reported unavailable with the feature as the remedy, and the record is sent to the policy's dead-letter topic and then rejected

### Requirement: System dead-lettering needs a configured topic
A processor with the system policy on a share group SHALL be refused at open with `FAILED_PRECONDITION` when the cluster dead-letters share groups but the group names no dead-letter topic, with a remedy naming the group and topic configs.

#### Scenario: A system policy on a group with no dead-letter topic
- **WHEN** a processor opens with the system policy on a share group of a cluster with share-group dead-lettering, but the group names no dead-letter topic
- **THEN** it is refused with `FAILED_PRECONDITION`, and the remedy names the group config for the dead-letter topic

### Requirement: Kafka messaging is secure
The driver SHALL authenticate with SASL PLAIN, SASL SCRAM, SASL OAUTHBEARER and mutual TLS. It SHALL ask for credentials and TLS material on every new connection to a broker, so that rotation needs no restart. Hostname verification SHALL stay on. A topic the account may not use SHALL fail with `PERMISSION_DENIED`, naming the topic, without closing the client.

#### Scenario: Credentials rotate under load
- **WHEN** the credential source returns a new SCRAM password while a processor runs
- **THEN** new broker connections use it, and the processor keeps running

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

### Requirement: Verify reaches every broker on its advertised address
Verify SHALL reach each broker on the address the cluster advertises for it, within the connect timeout and the caller's deadline, and SHALL fail an unreached broker with `UNAVAILABLE`, not sent, naming the broker, its address and the cause: the address does not resolve, the connection is refused or times out, TLS fails, or the broker does not answer.

#### Scenario: An address that does not resolve
- **WHEN** a broker advertises a host name the caller cannot resolve
- **THEN** that broker is a failure naming its address and that it does not resolve, and the other brokers keep their descriptions

#### Scenario: A broker that is cut
- **WHEN** one broker of three is unreachable at verify
- **THEN** verify returns within its deadline with that broker failed and the other two applied

### Requirement: Reads are batched per page
The driver SHALL serve a page of resources, and a read of several queries, with a number of Admin rounds that does not grow with the number of groups or topics in it: the groups' descriptions and offsets, the topics' partitions and their log offsets are each asked once for everything the page or the queries name. A query that fails SHALL fail alone, with every other query answered.

#### Scenario: A page of many subscriptions
- **WHEN** a consumer reads one query for each of twelve subscriptions, each naming its own group and topic
- **THEN** the driver asks for the group listing, the group descriptions, the groups' offsets, the topics' partitions and the log offsets in as many rounds as for two queries

#### Scenario: One query fails
- **WHEN** one of several queries names a topic that does not exist
- **THEN** the other queries are answered, and the failing query reports its own result

### Requirement: Unreachable bootstrap servers are classified
Before making a client for the bootstrap servers, the driver SHALL resolve each and open a connection to it, and SHALL give the client only those that answer. When none answers it SHALL fail at once with `UNAVAILABLE` and `UNREACHABLE`, not sent, naming the first server and its cause (`dns`, `refused` or `timeout`) in the error metadata and every server in the message.

#### Scenario: A name that does not resolve
- **WHEN** a consumer verifies a connection whose only bootstrap server does not resolve
- **THEN** verify fails at once as unavailable and not sent, with the cause `dns` and a message that the server does not resolve

#### Scenario: A closed port
- **WHEN** a consumer verifies a connection whose only bootstrap server refuses connections
- **THEN** verify fails at once, long before the deadline, with the cause `refused`

#### Scenario: One server answers
- **WHEN** a consumer connects with three bootstrap servers, one of which answers
- **THEN** the client is given that one server and the connection works

### Requirement: Hanging transactions are found and aborted on demand
The driver SHALL list, on demand and never on a watch, the transactions that hang: open on a partition for longer than the broker's `transaction.max.timeout.ms` and not listed by the coordinator as in progress, found with one producer read per broker for the partitions in scope. Each SHALL name its topic, partition, producer, epochs, start offset, the records it holds back and its age. Resolving one SHALL abort it, with a preview and an etag over its start offset and epoch, and SHALL fail with `FAILED_PRECONDITION` once it is no longer open.

#### Scenario: A transaction the coordinator still lists
- **WHEN** a transaction is open longer than the longest allowed but the coordinator lists it as ongoing
- **THEN** it is not listed as hanging, because the coordinator will abort it

#### Scenario: A transaction the coordinator does not know
- **WHEN** a producer has an open transaction on a partition older than the longest allowed, and the coordinator lists no transaction for it
- **THEN** it is listed with the records it holds back, and resolving it aborts it so that read-committed consumers move on

#### Scenario: Resolving one that has closed
- **WHEN** a hanging transaction is resolved after it was aborted
- **THEN** the resolution fails with `FAILED_PRECONDITION` and changes nothing

### Requirement: Broker configuration is a resource
The Kafka driver SHALL declare `kafka.broker-config`, of class `CONFIGURATION` with the verbs `LIST`, `GET` and
`UPDATE`. It SHALL list `*` for the cluster-wide default and one resource per broker in the cluster's metadata, and
SHALL read all configurations of a page with one `describeConfigs`.

#### Scenario: Listing a cluster of two brokers
- **WHEN** broker configurations are listed
- **THEN** `*`, `1` and `2` are returned, read with a single `describeConfigs`

### Requirement: Broker settings are attributes, without secrets
Settings SHALL be attributes named `kafka.config.<name>`, and SHALL never include a sensitive setting.
`kafka.config_read_only` SHALL name the settings only a restart changes, and `kafka.config_sources` SHALL name, per
overridden setting, `node`, `cluster` or `static`.

#### Scenario: A secret setting
- **WHEN** a broker has a sensitive setting
- **THEN** no attribute carries it

### Requirement: A dynamic broker setting is updated safely
`UPDATE` SHALL preview the before and after of the patched settings with an etag, and SHALL apply them with
`incrementalAlterConfigs`: `SET`, or `DELETE` when the value is empty. It SHALL wait until the change shows. It
SHALL refuse a setting that only a restart changes with `FAILED_PRECONDITION` and `IMMUTABLE_FIELD`, saying to set
it in `server.properties` and restart the broker, and a sensitive setting with `INVALID_ARGUMENT`, in both cases
without writing and without quoting the value.

#### Scenario: Changing the cluster default
- **WHEN** `message.max.bytes` of `*` is updated and read back
- **THEN** the new value shows with source `cluster`, and an empty value removes the override

#### Scenario: A setting that needs a restart
- **WHEN** an update names `log.dirs`
- **THEN** it is refused with `IMMUTABLE_FIELD` and nothing is written

### Requirement: A cluster-authorization refusal names what is needed

The driver SHALL report `ClusterAuthorizationException` as `PERMISSION_DENIED` with reason `NOT_AUTHORIZED`. When the
refused call is known, the message SHALL name the Admin call, the ACL operation and the resource type Kafka checks for
it, and the error metadata SHALL carry them under `kafka.api`, `kafka.acl_operation` and `kafka.acl_resource`. When
the call is not known, the message SHALL NOT guess an operation.

#### Scenario: An account without cluster rights

- **WHEN** the cluster refuses an update for lack of cluster authorization
- **THEN** the failure is `PERMISSION_DENIED` / `NOT_AUTHORIZED`

#### Scenario: Listing ACLs without Describe on the cluster

- **WHEN** an account with no ACL on the cluster resource lists ACLs
- **THEN** the failure names `describeAcls`, the `DESCRIBE` operation and the `CLUSTER` resource, in its message and its metadata

#### Scenario: An unknown call

- **WHEN** a cluster-authorization refusal comes from a call that passes no description
- **THEN** the message says the account is not authorized for this cluster-level operation and names no operation

### Requirement: Creating a topic is previewed and refuses an internal name

The driver SHALL preview creation of a topic as the topic that will exist: its name, its partition count, its replication factor and its settings. The preview SHALL ask the broker to validate the topic without creating it, and SHALL say that nothing has been created. Creating a topic whose name begins with `__`, or that the cluster marks internal, SHALL be refused with the reason that the cluster manages internal topics, and SHALL NOT call the broker to create or delete it. A partition count below 1 SHALL be refused. A replication factor below 1, or above the number of brokers the connection reached, SHALL be refused, and the refusal SHALL name how many brokers were reached. A setting the topic kind does not carry SHALL be refused in the preview. On apply, a refusal from the broker SHALL leave no topic.

#### Scenario: Creating a topic

- **WHEN** a caller previews creation of a topic with 6 partitions and replication factor 3, and three brokers were reached
- **THEN** the preview states that name, partition count, replication factor and settings, and applying it creates that one topic

#### Scenario: An internal name

- **WHEN** a caller previews creation of a topic named `__consumer_offsets`
- **THEN** the preview is refused with the reason that the cluster manages internal topics, and no topic is created

#### Scenario: Replication factor above the brokers reached

- **WHEN** a caller previews a replication factor of 3 and the connection reached 2 brokers
- **THEN** the preview is refused and names that 2 brokers were reached

#### Scenario: The broker rejects the topic

- **WHEN** the broker rejects the create
- **THEN** the caller receives the broker's reason and the topic does not exist

### Requirement: Deleting a topic names who still reads it

The driver SHALL preview deletion of a topic with an estimate of the records it holds (each partition's end offset minus its log start, summed) and the same estimate condition a lag uses, and SHALL name every group that still has offsets on that topic. The preview SHALL say that deleting the topic also deletes those groups' committed offsets, which Kafka removes once the metadata update reaches the group coordinator, and that a group that reads a topic of this name again starts from its reset policy. An internal topic SHALL be refused with the reason that the cluster manages internal topics, and SHALL NOT be deleted. A request that the topic must be empty SHALL be refused when the estimate is above zero, naming the estimate. The groups SHALL be read within the call's deadline on every supported cluster; groups that could not be read SHALL be counted in the preview, which SHALL then say that more groups than it names may hold offsets. The preview SHALL be stamped with an etag over the topic's identity and partition count, and a delete whose etag no longer matches SHALL be refused and change nothing.

#### Scenario: Groups still have offsets

- **WHEN** a caller previews deletion of a topic that two groups still have offsets on
- **THEN** the preview names both groups, gives the record estimate as an estimate, and says that deleting the topic also deletes those groups' offsets

#### Scenario: Many groups on an old cluster

- **WHEN** a caller previews deletion of a topic on Kafka 2.1 that 150 groups have offsets on
- **THEN** the preview names all of them before the default deadline

#### Scenario: An internal topic

- **WHEN** a caller previews deletion of a topic the cluster marks internal
- **THEN** the preview is refused with the reason that the cluster manages internal topics, and the topic remains

#### Scenario: Delete only if empty

- **WHEN** a caller asks to delete a topic only if it is empty, and the record estimate is above zero
- **THEN** the delete is refused and names the estimate, and the topic remains

#### Scenario: The topic changed after the preview

- **WHEN** the topic's partition count changes between the preview and the delete
- **THEN** the delete is refused as stale and the topic remains

### Requirement: Increasing partitions is validated before it is applied

The driver SHALL preview an increase of a topic's partition count by asking the broker to validate the new count without creating partitions. The preview SHALL show the current count and the new count, and SHALL say that records already written stay on their partitions and that a key can land on a new partition afterwards. A count lower than the topic's current count SHALL be refused, naming both counts, and SHALL NOT call the broker. A replica assignment SHALL be refused; placement is not part of this operation. The preview SHALL carry an etag over the current partition count, and an apply whose etag no longer matches SHALL be refused and change nothing. A count the broker rejects SHALL be shown on the preview, and nothing SHALL be applied.

#### Scenario: Six partitions become twelve

- **WHEN** a caller previews raising a topic from 6 partitions to 12 and then applies that preview
- **THEN** the preview shows 6 and 12 and the note about existing records and keys, the broker is asked to validate before anything is created, and the topic then has 12 partitions

#### Scenario: A shrink

- **WHEN** a caller previews lowering a topic from 12 partitions to 6
- **THEN** the preview is refused, names both counts, and the topic still has 12 partitions

#### Scenario: The broker rejects the count

- **WHEN** the broker rejects the validated count
- **THEN** the preview shows the broker's message and no partitions are added

### Requirement: Deleting a group never removes its members

The driver SHALL preview deletion of a group with its state and its members. When the group has members, or is rebalancing, the preview SHALL name the members and the delete SHALL be refused, and the driver SHALL NOT remove those members. A streams group SHALL stay read-only with the existing reason, and deletion SHALL be refused with that reason. A share group SHALL be deleted only where share groups are declared for the cluster, and only when it has no members. The preview SHALL carry an etag over the group's state, epoch and members, and a delete whose etag no longer matches SHALL be refused and change nothing.

#### Scenario: An empty group

- **WHEN** a caller previews deletion of an empty group and applies it
- **THEN** the preview shows the state and that there are no members, and the group is deleted

#### Scenario: A group with members

- **WHEN** a caller previews deletion of a group with two members
- **THEN** the preview names both members, the delete is refused, and both members are still in the group

#### Scenario: A streams group

- **WHEN** a caller previews deletion of a streams group
- **THEN** the delete is refused with the reason that the streams application owns the group

### Requirement: A cluster can have one schema registry

The driver SHALL accept one schema registry on a Kafka connection, a Confluent-compatible registry, or none. It SHALL list subjects, versions and compatibility in that vocabulary. An operation that registry does not offer SHALL be unavailable with that registry's reason, and the subject list SHALL still answer. With no registry configured, the capability SHALL be unavailable with the reason, and the driver SHALL NOT invent subjects. A registry kind other than none or confluent SHALL be refused with the reason. Credentials SHALL be asked for on each connection and SHALL NOT be returned on a read.

#### Scenario: A Confluent-compatible registry

- **WHEN** a caller lists subjects on a connection with a Confluent-compatible registry that has one subject
- **THEN** that subject is returned with its versions and compatibility

#### Scenario: No registry is configured

- **WHEN** a caller reads the registry capability on a connection with no registry
- **THEN** the capability is unavailable with the reason, and no subject is invented

#### Scenario: A kind this driver does not speak

- **WHEN** a caller sets the registry kind to a value other than none or confluent
- **THEN** the connection is refused at the schema check with the reason

#### Scenario: The registry does not offer an operation

- **WHEN** a caller attempts an operation the chosen registry does not offer
- **THEN** that operation is unavailable with the registry's reason, and the subject list is still available

#### Scenario: A credential never appears

- **WHEN** a registry call fails and the connection was given a credential
- **THEN** the credential is absent from the exception message and from the log line

### Requirement: Registration, compatibility and delete are previewed

The driver SHALL preview a schema registration, a compatibility change and a subject delete. The preview SHALL show the subject before and after, SHALL say that nothing has been written, and SHALL carry an etag over the subject, its versions and its compatibility. Where the registry can judge compatibility without writing, the preview SHALL include that result. Where it cannot, the preview SHALL say that the compatibility check happens on apply, and SHALL still write nothing. A schema the registry already has SHALL be stated with its existing id, and applying that preview SHALL NOT create a second version. An apply whose etag no longer matches SHALL be refused and change nothing.

Where the registry distinguishes a recoverable delete from a permanent one, the permanent delete SHALL be its own preview and SHALL say that the schemas cannot be restored.

#### Scenario: A registration is only a preview

- **WHEN** a caller previews registering a new schema for a subject and does not apply it
- **THEN** the preview names the subject and the schema type, and the subject has no new version

#### Scenario: The schema is already registered

- **WHEN** a caller previews a schema the registry already has
- **THEN** the preview states the existing id, and applying it does not create a second version

#### Scenario: A version arrived after the preview

- **WHEN** another version is registered for the subject between the preview and the apply
- **THEN** the apply is refused as stale and the subject is unchanged

#### Scenario: A permanent delete

- **WHEN** a caller previews a permanent delete on a registry that distinguishes one
- **THEN** the preview says the schemas cannot be restored, and nothing is deleted until that preview is applied

#### Scenario: A permanent-delete preview writes nothing

- **WHEN** a caller previews a permanent delete and does not apply it
- **THEN** the subject and its versions are unchanged

### Requirement: Keys and values decode to the record

The driver SHALL decode a key or value that carries a schema id into the record, for Avro, Protobuf and JSON Schema, and SHALL encode a record with the same serde as set out in "Encoding writes against a registered schema". A custom serde SHALL be a named binding on a topic's key or value and SHALL NOT replace those three types. A key or value with no schema, an id the registry does not have, or a serde the installation cannot run SHALL be returned undecoded with the reason, and the driver SHALL NOT invent fields.

#### Scenario: A record with a schema id

- **WHEN** a caller browses a value that carries a schema id the registry has
- **THEN** the value is the decoded record

#### Scenario: An unknown schema id

- **WHEN** a caller browses a value whose schema id the registry does not have
- **THEN** the value is undecoded with the reason, and no fields are invented

#### Scenario: A produced record reads back

- **WHEN** a caller produces a record with a subject and a serde, and then browses it
- **THEN** the browsed value is that record

#### Scenario: A custom serde cannot run

- **WHEN** a topic's value is bound to a custom serde the installation cannot run
- **THEN** the value is undecoded with the reason

#### Scenario: A serde named as a Java class is refused

- **WHEN** a caller decodes a payload with a serde named as a Java class
- **THEN** nothing is decoded and the reason is that the serde is not registered

#### Scenario: A tombstone has no schema id

- **WHEN** a caller decodes a tombstone
- **THEN** the value is undecoded with the reason no-schema-id, and it is not an empty record

### Requirement: Every replica reports its size and how far it lags

The driver SHALL report, for each replica of a partition, the broker, whether it is in the in-sync set, the bytes that replica holds, and how far its log lags the leader, in offsets. The bytes SHALL be read once for the brokers that hold the page, not once per partition. A broker that does not answer SHALL be named, and the replicas on brokers that did answer SHALL still be reported. The leader's size SHALL remain available when a follower's broker does not answer. Bytes SHALL NOT be presented as a record count.

#### Scenario: A follower is behind

- **WHEN** a caller reads a partition whose follower is 40 offsets behind the leader
- **THEN** the follower is listed with its byte size and an offset lag of 40, and the leader is listed with its own size

#### Scenario: One broker does not answer

- **WHEN** one of three brokers does not answer the log-directory read
- **THEN** that broker is named, and the replicas on the other two brokers are still reported

### Requirement: Local and tiered offsets are a capability

Where the cluster can answer a local log start and a tiered offset, the driver SHALL report both on the partition. Where the cluster rejects that read, the driver SHALL declare the capability unavailable with the broker's reason and SHALL NOT invent the numbers. Where the topic is not tiered, the local log start SHALL equal the log start and the tiered offset SHALL be reported as unknown, with the reason that the topic is not tiered. Eligible leader replicas SHALL keep the capability the driver already declares.

#### Scenario: A tiered topic

- **WHEN** a caller reads a partition of a topic that stores data remotely, on a cluster that supports the read
- **THEN** the partition shows its local log start and its tiered offset

#### Scenario: A cluster that cannot report them

- **WHEN** a caller reads the capability on a cluster that rejects the local and tiered offset read
- **THEN** the capability is unavailable with the broker's reason, and no local or tiered offset is invented

#### Scenario: A topic that is not tiered

- **WHEN** a caller reads a partition of a topic that is not tiered, on a cluster that supports the read
- **THEN** the local log start equals the log start and the tiered offset is unknown, with the reason that the topic is not tiered

### Requirement: Preferred-leader election is previewed and preferred only

The driver SHALL preview an election of the preferred leader for a set of partitions. The preferred leader is the first replica. The preview SHALL name each partition whose leader would change and each that already has its preferred leader, and SHALL carry an etag over the current leaders and replica sets. Apply SHALL ask the broker for a preferred election only. An unclean election SHALL NOT be offered. An apply whose etag no longer matches SHALL be refused and change nothing. Where the broker rejects the operation as unsupported, the driver SHALL report that capability unavailable with the broker's reason.

#### Scenario: One partition is not on its preferred leader

- **WHEN** a caller previews a preferred election for two partitions, and only the first has a leader other than its first replica
- **THEN** the preview names the first as changing and the second as already preferred, and applying it elects the preferred leader of the first

#### Scenario: Leaders moved after the preview

- **WHEN** a partition's leader changes between the preview and the apply
- **THEN** the apply is refused as stale and no election is sent

### Requirement: Reassignment is previewed, throttled and cancellable

The driver SHALL preview a new replica set for a partition, showing the current replicas, the new replicas, the replication factor before and after, and an estimate of the bytes to copy (the sizes of the replicas that would be added). The preview SHALL carry the throttle the caller set, in bytes per second, and an estimate of duration as those bytes divided by that rate, labeled an estimate. A new replication factor below the topic's `min.insync.replicas` SHALL be refused in the preview, naming both numbers, and SHALL NOT be applied. The preview SHALL carry an etag over the current replicas, the in-sync set, the leader and any reassignment already in progress for that partition. An apply whose etag no longer matches, including one that overlaps a reassignment already in progress, SHALL be refused and change nothing.

The driver SHALL list reassignments in progress. Cancelling one SHALL be its own preview and SHALL use the same etag rule.

When a reassignment this driver started finishes, the throttle entries this operation added SHALL be removed, including after the caller restarts. A throttle value that was already set SHALL be restored to the value it had, and the preview SHALL have said so. The driver SHALL NOT clear a throttle it did not set.

Where the broker rejects reassignment as unsupported, the driver SHALL report that capability unavailable with the broker's reason.

#### Scenario: Adding a replica

- **WHEN** a caller previews adding broker 3 to a partition that is on brokers 1 and 2, with a throttle, and then applies it
- **THEN** the preview shows the current replicas, the new replicas, the bytes to copy as an estimate, and the throttle, and the partition's reassignment is in progress

#### Scenario: Replication factor below min.insync.replicas

- **WHEN** a caller previews a replica set of 2 for a topic whose `min.insync.replicas` is 3
- **THEN** the preview is refused, names both numbers, and the replica set is unchanged

#### Scenario: A throttle that was already there

- **WHEN** a caller starts a reassignment while a replication throttle is already set, and the reassignment then finishes
- **THEN** the throttle is back to the value it had before this operation

#### Scenario: Cancelling

- **WHEN** a caller previews cancellation of a reassignment that is in progress and applies it
- **THEN** the reassignment is no longer in progress and the partition's replicas are unchanged from before the move

#### Scenario: Another move is already running

- **WHEN** a caller applies a reassignment for a partition that already has one in progress
- **THEN** the apply is refused as stale and the in-progress reassignment is left as it was

### Requirement: Encoding writes against a registered schema

The driver SHALL encode a record against a schema already registered under the subject, its latest version or a version the caller names, so that decoding the bytes returns the record. It SHALL refuse a record that does not fit that schema, naming the field, and SHALL NOT register a schema, change a compatibility level, or otherwise write to the registry while encoding.

#### Scenario: Encode against the latest version

- **WHEN** a caller encodes a record for a subject that holds several versions, naming no version
- **THEN** the record is written with the latest version's schema, and the result names that version and its schema id

#### Scenario: Encode against a named version

- **WHEN** a caller encodes a record and names version 1 of a subject whose latest version is 2
- **THEN** the record is written with version 1's schema, and the result names version 1

#### Scenario: A record that does not fit is refused

- **WHEN** a caller encodes a record with a field the schema does not have, a missing required field, or a value of the wrong type
- **THEN** the call is refused as INVALID_ARGUMENT naming the field, and nothing is sent

#### Scenario: Encoding registers nothing

- **WHEN** a caller encodes a record, whether it succeeds or is refused
- **THEN** the subject's version list, its compatibility level and the registry's subjects are unchanged, and the driver has made no write request

#### Scenario: An unknown subject or version

- **WHEN** a caller encodes a record for a subject the registry does not have, or names a version the subject does not have
- **THEN** the call is refused as NOT_FOUND, and no schema is registered

#### Scenario: A Protobuf schema with several messages

- **WHEN** a caller encodes a record for a Protobuf schema that declares several messages, naming one
- **THEN** that message is written with its message-index framing, and naming none writes the first message

#### Scenario: A JSON Schema record is validated

- **WHEN** a caller encodes a record that violates the registered JSON schema
- **THEN** the call is refused as INVALID_ARGUMENT naming the field

### Requirement: A log copies records and never moves or deletes them
The driver SHALL declare `COPY_MESSAGES` on topics and partitions and SHALL copy records named by partition and offset, at most 1,000 per call, to a topic or a partition. A reference whose offset holds no record SHALL be reported as not done, with the reason. Move and delete SHALL be declared unavailable on every kind, with the reason that a log cannot remove a record, and SHALL never be emulated.

#### Scenario: Copying records leaves the source
- **WHEN** three records of `orders` are copied by offset to `orders.replay`
- **THEN** `orders` still holds them, and `orders.replay` holds a copy of each

#### Scenario: A record removed by retention
- **WHEN** one of the referenced offsets was removed by retention before the copy
- **THEN** the other records are copied and that reference is not done, with the reason

#### Scenario: Moving or deleting is not offered
- **WHEN** a consumer checks whether a Kafka record can be moved or deleted
- **THEN** both are unavailable, with the reason that a log cannot remove a record, and copy is not refused

### Requirement: Record headers are kept exactly
A record read through the driver SHALL carry its headers in the `kafka` extension as read: every header, in order, with duplicate names, any bytes and null values. A copy of it sent unchanged SHALL be written with those headers verbatim. A copy whose neutral headers or properties were changed SHALL be encoded afresh.

#### Scenario: Duplicate and binary headers survive a copy
- **WHEN** a record with two `trace` headers, a non-UTF-8 header value and a null header value is read and sent as `copyOf` to another topic
- **THEN** the copy has the same headers, in the same order, with the same bytes

#### Scenario: A changed copy is encoded afresh
- **WHEN** a copy has a property added before it is sent
- **THEN** it is written through the neutral mapping, with the added property, and not with the headers it was read with

### Requirement: A share group reports its dead-letter topic
A share group that names a dead-letter topic SHALL report it as `StandardAttributes.DEAD_LETTER`, read in the listing's batched configuration read. A group configuration that cannot be read SHALL leave the attribute out without failing the listing.

#### Scenario: A share group with a dead-letter topic
- **WHEN** a share group sets `errors.deadletterqueue.topic.name` to `payments.dlq`
- **THEN** the group's attributes name `payments.dlq` as its dead-letter destination

### Requirement: The brokers' authorizer is a capability

The driver SHALL report the capability `kafka.authorizer`, probed once per connection by describing the ACLs that match nothing. An answer, or a refusal for lack of permission, SHALL make it available. A SecurityDisabled refusal SHALL make it unavailable, with the setting that turns an authorizer on as its remedy. A probe that could not tell SHALL be unknown and SHALL be asked again; a definite answer SHALL be kept until the connection is reconfigured.

#### Scenario: A cluster with an authorizer

- **WHEN** a caller probes a cluster whose brokers run an authorizer
- **THEN** `kafka.authorizer` is available

#### Scenario: A broker without one

- **WHEN** a caller probes a broker that runs no authorizer
- **THEN** `kafka.authorizer` is unavailable and the remedy names `authorizer.class.name`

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

### Requirement: A refused log-dir or reassignment read leaves those attributes unanswered

When Kafka refuses `describeLogDirs` or `listPartitionReassignments` for authorization, a partition listing SHALL
still return every partition, SHALL leave the replica sizes and lags, or the reassignment, unanswered, and SHALL carry
on each partition the refusal's reason and the permission that would answer it ("Describe on the cluster resource").
Any other failure of these calls SHALL fail the listing as before.

#### Scenario: Partitions without cluster Describe

- **WHEN** an account with Describe on a topic but not on the cluster lists the topic's partitions with sizes
- **THEN** every partition is listed with its leader and replicas, no size, `kafka.log_dirs_unavailable` set, and `kafka.log_dirs_permission` = "Describe on the cluster resource"

#### Scenario: Reassignments refused

- **WHEN** the same account lists partitions with the reassignment attribute
- **THEN** every partition is listed, none carries `kafka.reassignment`, and each carries `kafka.reassignment_unavailable` and `kafka.reassignment_permission`

### Requirement: KRaft-only capabilities are unavailable by mode on a ZooKeeper cluster

On a cluster in ZooKeeper mode, the controller quorum, fenced brokers, eligible leader replicas, share groups, streams
groups and consumer-protocol groups SHALL be assessed unavailable with cause `MODE`, a reason that begins "Only on
KRaft clusters", and no remedy. On a KRaft or unknown-mode cluster their assessments SHALL be unchanged.

#### Scenario: A ZooKeeper-mode cluster

- **WHEN** the driver assesses a Kafka 3.6 cluster in ZooKeeper mode
- **THEN** each of the six capabilities is unavailable, cause `MODE`, reason beginning "Only on KRaft clusters", and none offers `kafka-features.sh`

#### Scenario: A KRaft cluster without streams groups

- **WHEN** the driver assesses a KRaft cluster that finalizes `streams.version` at 0 but supports 1
- **THEN** streams groups are unavailable with cause `CONFIGURATION` and the `kafka-features.sh` remedy, as before

### Requirement: A topic list survives a refused settings read
The driver SHALL list a topic whose settings the cluster refuses to describe, leaving its `kafka.config.*`
attributes absent and setting `kafka.configs_unavailable` (the cluster's reason) and `kafka.configs_permission`
(the permission that would answer). It SHALL NOT ask for settings when the query's projection holds no setting and
neither marker.

#### Scenario: An account that may describe a topic but not read its settings
- **WHEN** the cluster refuses `describeConfigs` for a topic with an authorization error
- **THEN** the topic is listed with its partitions and the two markers, and no other topic is lost

#### Scenario: A projection without settings
- **WHEN** a query projects only `kafka.partitions`
- **THEN** the driver makes no `describeConfigs` call

### Requirement: A group list never fails on a group of another type
The driver SHALL describe a group as a consumer group only when its protocol type is empty or `consumer`, and as a
share or streams group by those groups' own requests. A group of any other protocol type (a Kafka Connect worker's, for
one) SHALL be listed without member details and SHALL NOT fail the listing.

#### Scenario: A cluster with a Kafka Connect worker
- **WHEN** the cluster lists a consumer group, a group with protocol type `connect` and a share group
- **THEN** the consumer and share groups are described and the `connect` group is listed without members

#### Scenario: Reading and changing a group of another protocol type
- **WHEN** a client gets, deletes, resets the offsets of or removes a member from a listed group whose protocol type is
  `connect`
- **THEN** a get returns the group with its type, state and `kafka.protocol_type` and a read-only reason, never "gone"
- **AND** an offset reset or member removal is refused with `FAILED_PRECONDITION` naming the protocol type
- **AND** a delete succeeds only when the group is empty, and is otherwise refused with `FAILED_PRECONDITION`
