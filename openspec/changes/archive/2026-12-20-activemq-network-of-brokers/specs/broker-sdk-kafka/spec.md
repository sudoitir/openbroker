## MODIFIED Requirements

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

## ADDED Requirements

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
