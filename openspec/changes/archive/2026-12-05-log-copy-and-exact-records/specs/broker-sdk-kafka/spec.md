## ADDED Requirements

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

## REMOVED Requirements

### Requirement: Per-message operations are declared unavailable
**Reason**: Copy is not removal. It writes a new record to another topic, which a log can honestly do.
**Migration**: Replaced by "A log copies records and never moves or deletes them": move and delete stay unavailable, and copy is declared.
