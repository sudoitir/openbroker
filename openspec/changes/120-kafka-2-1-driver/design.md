## Context

The driver named a cluster below Kafka 3.3 from one broker's `ApiVersions` answer and declared election and
reassignment available until a broker refused the call. Kafka 2.1 added no API key over 2.0, so the new floor cannot
be named by a key. ADR-0051 records the decision; this file is the shape.

## Decisions

### The API table of the cluster

`ApiVersions.readAll` asks a list of addresses in parallel (virtual threads, at most 64, within the caller's
deadline) with the v0 `ApiVersions` request, which needs no credentials. `ClusterApis` is the intersection: a key is
in it only when every answering broker serves it, at the lowest of their newest versions, with `reached`, `silent`
and `truncated`. `complete()` is true only when all brokers answered.

`KafkaCluster.apis` reads it from the brokers `describeCluster` advertises (falling back to the bootstrap servers),
keeps it once a broker has answered, and clears it on `reconfigure`. The floor check before any Admin call uses the
bootstrap servers alone.

### Requirements

`ApiRequirements` lists, per capability, the API keys and versions it needs, with the release that first had them:

| Capability | Needs | Since |
| --- | --- | --- |
| `kafka.preferred-election` | `ElectLeaders` (43) | 2.2 |
| `kafka.broker-config-write` | `IncrementalAlterConfigs` (44) | 2.3 |
| `kafka.reassignment` | `AlterPartitionReassignments` (45), `ListPartitionReassignments` (46) | 2.4 |
| `kafka.group-offset-delete` | `OffsetDelete` (47) | 2.4 |
| `kafka.group-member-removal` | `LeaveGroup` (13) at version 3 | 2.4 |
| `kafka.transacted-offsets` | `TxnOffsetCommit` (28) at version 3 | 2.5 |
| `kafka.client-quotas` | `DescribeClientQuotas` (48), `AlterClientQuotas` (49) | 2.6 |

An assessment is AVAILABLE only when the table is complete and serves every row, UNAVAILABLE (cause `VERSION`, with
the release in its reason and remedy) when any answering broker lacks one, and UNKNOWN otherwise. An unavailable
capability is decided once per connection, so `Needs.require` refuses the request before it is sent. The transaction
listing (3.0), the quorum (mode), and the `group.version`, `streams.version` and eligible-leader features keep their
own assessments in `ClusterFeatures` and gain a cause.

Not in the table, on purpose: the topic delete's effect on a group's offsets (ADR-0045) is the broker's own and uses no
Admin call, and the transaction listing and hanging transactions already degrade by release.

### Transactions

A transacted receiver or processor commits the consumed offsets with the producer's transaction under the group's
generation (KIP-447). Kafka's client refuses that on a broker that serves `TxnOffsetCommit` below version 3, so the
transport leaves `TRANSACTED` out of its declared guarantees there (a sender-only transaction on such a cluster is
declared away with it, as the guarantee is one thing). Where the table cannot say, it stays declared and a call settles it.

### Probing

Each probe waits at most three seconds and no longer than the caller's deadline, so one broker that accepts and never
answers costs that and not the whole read budget. A connection keeps each broker's answer and asks a silent one again: a table with a silent broker is read again after thirty seconds, and `verify`, which re-reads
the cluster, asks every broker afresh, so a broker upgraded in place is seen then and on a new description.

### Naming the release

A cluster that reports `metadata.version` is named from it, as before. Without one, from the table:
`ListTransactions` is "at least 3.0", `DescribeProducers` "at least 2.8", and Produce at 7 or more with Fetch at 10 or
more "at least 2.1" (the newest versions of Kafka 2.1; Kafka 2.0 tops out at 6 and 8). Anything else is "before 2.1".
No broker answering names nothing and refuses nothing.

### Topic ids

A broker before 2.8 reports the all-zero id. The topic then carries no `kafka.topic_id`, and the etag of a delete or an
increase includes the replica assignment, so a topic deleted and created again under its name is not mistaken for the
old one.

### Tests

The ZooKeeper-mode integration tests end in `PreKRaftIT`: `KafkaPreKRaftIT` and `KafkaTopicLifecyclePreKRaftIT` use
the shared cluster of the `zookeeper` profile; `Kafka21PreKRaftIT`, `Kafka28PreKRaftIT` and
`KafkaBelowFloorPreKRaftIT` start a broker of their own release (`versions` profile). ZooKeeper is a container the broker
needs; no test connects to it. The Enforcer bans `org.apache.zookeeper` in the module.

## Risks

- Kafka 2.1 images are Confluent Platform 5.1.4, amd64 only.
- The TCK on the 2.1 leg may find a gap the integration tests do not; each gap is declared unavailable, not worked
  around.
