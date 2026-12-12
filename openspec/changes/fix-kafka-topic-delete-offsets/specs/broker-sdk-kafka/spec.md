## MODIFIED Requirements

### Requirement: Deleting a topic names who still reads it

The driver SHALL preview deletion of a topic with an estimate of the records it holds (each partition's end offset minus its log start, summed) and the same estimate condition a lag uses, and SHALL name every group that still has offsets on that topic. The preview SHALL say that deleting the topic also deletes those groups' committed offsets, which Kafka removes once the metadata update reaches the group coordinator, and that a group that reads a topic of this name again starts from its reset policy. An internal topic SHALL be refused with the reason that the cluster manages internal topics, and SHALL NOT be deleted. A request that the topic must be empty SHALL be refused when the estimate is above zero, naming the estimate. The preview SHALL be stamped with an etag over the topic's identity and partition count, and a delete whose etag no longer matches SHALL be refused and change nothing.

#### Scenario: Groups still have offsets

- **WHEN** a caller previews deletion of a topic that two groups still have offsets on
- **THEN** the preview names both groups, gives the record estimate as an estimate, and says that deleting the topic also deletes those groups' offsets

#### Scenario: An internal topic

- **WHEN** a caller previews deletion of a topic the cluster marks internal
- **THEN** the preview is refused with the reason that the cluster manages internal topics, and the topic remains

#### Scenario: Delete only if empty

- **WHEN** a caller asks to delete a topic only if it is empty, and the record estimate is above zero
- **THEN** the delete is refused and names the estimate, and the topic remains

#### Scenario: The topic changed after the preview

- **WHEN** the topic's partition count changes between the preview and the delete
- **THEN** the delete is refused as stale and the topic remains
