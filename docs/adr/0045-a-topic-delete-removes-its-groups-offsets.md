# ADR-0045: A topic delete removes its groups' offsets

- **Status**: accepted
- **Date**: 2026-12-12
- **Deciders**: Mahdi Amirabdollahi

## Context

ADR-0036 made the Kafka topic delete preview name every group that still has offsets on the topic, and said that deleting the topic does not erase those offsets. That is wrong. Kafka deletes every consumer group's committed offsets for a deleted topic once the metadata update reaches the group coordinator (KAFKA-2000, fixed in Kafka 0.10.2.0; `GroupCoordinator.handleDeletedPartitions`). The driver supports Kafka 2.8 and later, so the clause was wrong on every supported version.

An operator who read that the offsets remain could expect a group to resume where it was after the topic is recreated. It does not: it starts from its reset policy.

## Decision

- A delete preview names the groups whose committed offsets Kafka deletes with the topic. Each is reported under `KafkaKinds.OFFSETS_DELETED` (`kafka.offsets_deleted.`) followed by the group's name, with the value "offsets deleted with the topic".
- The preview's note says that deleting the topic also deletes those groups' committed offsets, and that a group that reads a topic of this name again starts from its reset policy. The estimate reason stays.
- `KafkaKinds.OFFSETS_KEPT` is removed, not aliased. A caller that matches the old prefix must match the new one.
- The integration test reads the group's committed offsets after a delete and expects none of the topic's partitions.

This supersedes the offsets clause of ADR-0036. The rest of ADR-0036 stands.

## Consequences

- The preview tells the truth about what a delete costs a group.
- A breaking change for a caller that matches `kafka.offsets_kept.`.
- The deletion reaches the group coordinator after the delete is accepted, so a read right after the delete can still show the offsets for a moment.

## Alternatives considered

- **Keep the old key and change only the text.** A key named "kept" would contradict its value.
- **Drop the group list.** An operator still needs to know which groups a delete affects.
