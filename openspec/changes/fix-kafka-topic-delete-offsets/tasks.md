## 1. Preview

- [x] 1.1 Rename `KafkaKinds.OFFSETS_KEPT` to `OFFSETS_DELETED` (`kafka.offsets_deleted.`), and change the per-group value and the delete note in `Topics`. Check: `KafkaTopicLifecycleIT`.

## 2. Proof

- [x] 2.1 `KafkaTopicLifecycleIT` asserts the preview note, and that after the delete the group's committed offsets hold none of the topic's partitions. Check: `KafkaTopicLifecycleIT`.

## 3. Documents

- [x] 3.1 ADR-0045 and its index entry; ADR-0036's status line says it is superseded in part.
