## Why

Real estates still run Kafka before 2.8, and the driver's floor was 2.8. Kafka 2.1 is the oldest broker the current
Kafka clients reach (KIP-896), and the Admin API serves every read the driver needs from there. Version-dependent
features were also decided in three different ways: by a release label, by the first broker that answered, and by
trying the call. None of them is honest for a cluster in the middle of a rolling upgrade.

## What Changes

- The supported range becomes Kafka 2.1 and later. A cluster below 2.1 is refused at verify, by name, before any
  Admin call.
- The API table is read from every advertised broker and intersected: a feature is present only when every broker
  that answered serves it, at the lowest of their versions. A broker that did not answer makes the feature unknown.
- The floor is named from the newest `Produce` and `Fetch` versions, because Kafka 2.1 added no API key.
- Preferred-leader election, reassignment, dynamic broker settings, deleting a group's offsets, removing group members
  and client quotas are decided from that table. A request for one that a broker lacks is refused before it is sent.
  Two capabilities are new: `kafka.broker-config-write`, `kafka.group-offset-delete`, and `kafka.group-member-removal`.
- `Assessment` gains an optional `cause` (`VERSION`, `MODE` or `CONFIGURATION`) for an unavailable capability.
- A topic on a broker before 2.8 reports no topic id, and its etag follows its replica assignment.
- No ZooKeeper client, dependency or endpoint exists in the module, and the build bans one. The ZooKeeper-mode tests
  are renamed for what they prove and reach the cluster through the Admin API only.
- The test matrix gains a Kafka 2.1 leg (with the TCK) and a below-floor Kafka 2.0 leg.

## Capabilities

### Modified Capabilities

- `broker-sdk-kafka`: the supported range, how a cluster is named, how features are declared, the oldest cluster the
  TCK runs on.
- `broker-sdk`: an assessment may carry the cause of an unavailable capability.

## Impact

Additive API (`Assessment.cause`, three capability ids). Behaviour: a cluster the driver refused now connects. ADR-0051
supersedes ADR-0032. Released as 0.19.0.
