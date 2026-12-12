## Why

The Kafka driver's topic delete preview names the groups that have offsets on the topic and says that deleting the topic does not erase those offsets. That is wrong. Kafka deletes every consumer group's committed offsets for a deleted topic once the metadata update reaches the group coordinator (KAFKA-2000, fixed in Kafka 0.10.2.0). The driver supports Kafka 2.8 and later, so the preview is wrong on every supported version.

An operator who reads "offsets remain" may decide a delete is safe to undo by recreating the topic, or expect a group to resume where it was. Neither is true: a group that reads a topic of the same name again starts from its reset policy.

## What Changes

- The delete preview still names every group that has committed offsets on the topic. It now says that deleting the topic also deletes those offsets, and that a group that reads a topic of this name again starts from its reset policy.
- The per-group change value reads "offsets deleted with the topic".
- **BREAKING:** the per-group change key prefix `KafkaKinds.OFFSETS_KEPT` (`kafka.offsets_kept.`) becomes `KafkaKinds.OFFSETS_DELETED` (`kafka.offsets_deleted.`). A caller that matches the prefix must match the new one.
- The integration test proves, against a real broker, that a deleted topic's partitions disappear from the group's committed offsets.
- ADR-0045 records the decision and supersedes the offsets clause of ADR-0036.

## Capabilities

### New Capabilities

- None.

### Modified Capabilities

- `broker-sdk-kafka`: the delete preview says the groups' offsets are deleted with the topic.

## Impact

- **Code:** `openbroker-kafka`: `KafkaKinds`, `Topics`, and `KafkaTopicLifecycleIT`.
- **Documents:** ADR-0045; ADR-0036's status line.
