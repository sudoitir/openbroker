# ADR-0051: Kafka 2.1 is the floor, and features are read from every broker's API versions

- **Status**: accepted
- **Date**: 2026-12-18
- **Deciders**: Mahdi Amirabdollahi
- **Supersedes**: [ADR-0032](0032-kafka-2-8-is-supported-and-named-from-apiversions.md)

## Context

ADR-0032 set the floor at Kafka 2.8 because 2.8 is the first release with `DescribeProducers`, the newest API key a
cluster without `metadata.version` could be told apart by. Real estates still run older brokers. KIP-896 removed the
protocol versions older than Kafka 2.1's from Kafka 4.0, and the Java clients (producer, consumer, Admin) throw
`UnsupportedVersionException` against a broker that does not serve the versions they keep; Kafka 2.1 is the oldest
broker they reach. A driver run against a real Kafka 2.1.1 broker (Confluent Platform 5.1.4) with the 4.4 client
connects and reads topics, partitions, groups, configurations and ACLs through the Admin API.

Three things in the driver were wrong for older clusters, or for any cluster in the middle of a rolling upgrade:

- the API table came from the first bootstrap address that answered, so one upgraded broker spoke for all;
- preferred election and reassignment were declared available until a broker rejected the call, which is presence by
  trial;
- Kafka 2.1 added no API key over 2.0 (`ApiKeys` at 2.0.0 and 2.1.0 list the same keys), so the floor cannot be named by a
  key, as 2.8 and 3.0 could.

## Decision

**The floor is Kafka 2.1, through the Admin API only.** The module has no ZooKeeper client, dependency or endpoint,
and the Enforcer bans `org.apache.zookeeper` in it. A test may start a ZooKeeper-mode cluster and reaches it through the
Admin API only.

**The floor is named by version.** The newest `Produce` and `Fetch` versions a broker serves are 6 and 8 in Kafka 2.0
and 7 and 10 in Kafka 2.1 (`ProduceRequest` and `FetchRequest` at the tags 2.0.0 and 2.1.0; the same baseline KIP-896
keeps). A cluster whose brokers serve neither is refused as "before 2.1", by name and before any Admin call. Without
`metadata.version`, the table names 3.0 (`ListTransactions`), 2.8 (`DescribeProducers`) and 2.1; with it, the release
comes from `metadata.version` as before.

**Presence comes from the API versions every broker serves.** The v0 `ApiVersions` request, which needs no credentials,
is sent to every advertised broker (at most 64, in parallel, within the deadline). A feature is present when every
answering broker serves its keys at the versions it needs, so a rolling upgrade is assessed at its oldest broker. A broker
that did not answer makes a feature every other broker serves unknown, not available; a feature an answering broker
lacks is unavailable whatever the silent ones say. Preferred election, reassignment, dynamic broker settings, group
offset deletion, member removal and client quotas are decided this way. A request that needs a lacking feature is
refused before it is sent. Calls remain only for what the table cannot say: whether an authorizer is configured and
whether tiered offsets are served.

| Capability | Needs | Since | Source |
| --- | --- | --- | --- |
| `kafka.preferred-election` | key 43 | 2.2 | `ApiKeys` 2.2.0 (`ELECT_PREFERRED_LEADERS`; `ELECT_LEADERS` from 2.4) |
| `kafka.broker-config-write` | key 44 | 2.3 | `ApiKeys` 2.3.0; the 4.x Admin has no `alterConfigs` |
| `kafka.reassignment` | keys 45, 46 | 2.4 | `ApiKeys` 2.4.0 |
| `kafka.group-offset-delete` | key 47 | 2.4 | `ApiKeys` 2.4.0 |
| `kafka.group-member-removal` | key 13 at version 3 | 2.4 | `LeaveGroupRequest.json` 2.3.0 (versions 0-2) and 2.4.0 (0-4) |
| `kafka.transacted-offsets` | key 28 at version 3 | 2.5 | `TxnOffsetCommitRequest.json` (KIP-447); the 4.x client refuses group metadata below it |
| `kafka.client-quotas` | keys 48, 49 | 2.6 | `ApiKeys` 2.6.0 |
| `kafka.transaction-listing` | key 66 | 3.0 | KIP-664 |

An unavailable assessment carries a cause (`VERSION`, `MODE` or `CONFIGURATION`), the release or setting that provides
it, and is never emulated. This extends ADR-0031's per-feature declaration down to 2.1.

**`TRANSACTED` follows the brokers.** The guarantee is a consumer's offsets committed with a producer's transaction under
the group's generation (KIP-447, Kafka 2.5). The transport declares it only where the brokers serve it, so a cluster
below 2.5 offers `AT_MOST_ONCE` and `AT_LEAST_ONCE` and nothing promises more than the broker keeps.

**A topic created without sizes takes the broker's defaults.** `CreateTopics` can be sent without a partition count and
replication factor from Kafka 2.4 (version 4, KIP-464). Before it the driver reads `num.partitions` and
`default.replication.factor` from a broker and sends them, so the topic gets what the broker would have given it.

**A topic without an id is told apart by its replicas.** A broker before 2.8 reports the all-zero topic id; the topic
then carries none, and the etag of a delete or an increase includes the replica assignment.

## Consequences

- Kafka 2.1 to 2.7 estates connect, with every gap stated and its remedy named.
- A mixed-version cluster is assessed honestly, at the cost of one probe per broker per connection (kept until `verify` re-reads the cluster or the
  connection is reconfigured; a table with a silent broker is read again after thirty seconds). A cluster larger than 64 brokers is assessed on the first 64 and says it is not complete.
- A broker that does not answer the probe leaves its features unknown, which an operator sees as "not known" rather than
  as a refusal.
- The test matrix gains a Kafka 2.1 leg (Confluent Platform 5.1.4, with the TCK) and a below-floor 2.0 leg (5.0.4) in place
  of 2.6; the 5.x images exist for amd64 only. The ZooKeeper-mode tests are renamed `*PreKRaftIT`.
- The client library stays the 4.x line. A 4.x client cannot talk to a broker before 2.1, so nothing below the floor can
  be served without a second client, which this decision does not add.
- The floor and the "Kafka 2.1 to 2.8 clients are partially compatible" statement come from Kafka's compatibility and 4.0
  upgrade documentation (ctx7, `/apache/kafka`) and KIP-896; the per-API thresholds come from Kafka's source at each release
  tag (`ApiKeys`, `ProduceRequest`, `FetchRequest` and the request JSON files), read on 2026-12-18.

## Alternatives considered

- **A release label decides features.** Wrong after a partial upgrade, and ADR-0031 already said presence comes from the
  APIs.
- **Try the call and read `UnsupportedVersionException`.** Presence by trial, and for a write it changes the cluster to
  find out.
- **Kafka's internal `ApiKeys` and `NodeApiVersions`.** They change between releases (ADR-0031).
- **A ZooKeeper endpoint for Kafka 2.0 to 2.7.** Not wanted: nothing connects to ZooKeeper.
- **The first answering broker speaks for the cluster.** It is the bug above.
