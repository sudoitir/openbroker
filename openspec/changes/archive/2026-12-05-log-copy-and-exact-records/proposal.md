## Why

A Kafka log cannot remove a record, so the driver declares move and delete unavailable, which is right. It declares copy unavailable too, for the same reason, which is wrong: copying a record to another topic writes a new record there and leaves the source as it was. Tools built on the SDK therefore cannot copy records between topics, or re-drive a dead-letter topic back to where its records came from, without dropping to the native client.

Even with the verb declared, a copy through the SDK would not be exact. The Kafka codec reads a record's headers into the neutral model, where duplicate header names collapse, null values become empty, and bytes that happen to be UTF-8 become text. Sending `OutboundMessage.copyOf(message)` then writes headers rebuilt from that model, in its own order and with type headers added, so the copy differs from what was read. `copyOf`'s Javadoc promises otherwise.

A share group can name its own dead-letter topic (`errors.deadletterqueue.topic.name`), and the broker sends records there. The driver reads that setting for its processor but does not report it, so a consumer of the SDK cannot see which topics hold a cluster's dead letters.

## What Changes

- A Kafka message read through the SDK carries its record's headers exactly as read: every header, in order, duplicates kept, any bytes, null kept as null. They travel in the `kafka` extension under `headers`.
- Sending a copy of a message read from Kafka (`OutboundMessage.copyOf`) writes those headers verbatim, with the key, the value and the timestamp, when the copy's neutral headers and properties are still the ones the record was read with. A copy that was changed is encoded afresh, as now.
- `OutboundMessage.copyOf` refuses a message whose body was cut, because a cut copy is not a copy. Its Javadoc becomes the contract for every driver: sent through a sender of the same system, the driver writes what it read.
- Kafka topics and partitions declare `COPY_MESSAGES`. `Messages.bulk` with `Selection.ById` and `MessageAction.Copy` copies records within one connection. It accepts at most 1,000 references per call, and refuses `ByFilter` and `All`.
- The access probe reports copy as not yet tried. Move and delete stay unavailable, with a reason that covers only them.
- A share group reports its dead-letter topic as `StandardAttributes.DEAD_LETTER`.
- The TCK gains two cases:
  - a copy within a connection leaves the source and reproduces the message;
  - a message copied across two connections of the same system is reproduced exactly.
- This is a minor release (0.16.0). The behaviour of `copyOf` on a cut message is breaking: it was accepted before and is refused now.

## Capabilities

### New Capabilities

- None.

### Modified Capabilities

- `broker-sdk`: an exact copy is a contract of `copyOf`, and the TCK proves it.
- `broker-sdk-kafka`:
  - copy is declared, and move and delete are not;
  - headers are kept exactly;
  - a share group reports its dead-letter topic.

## Impact

- **Code:**
  - `openbroker-api`: `OutboundMessage`.
  - `openbroker-kafka`: `RecordCodec`, `KafkaKinds`, `KafkaAccess`, `KafkaMessages`, the share-group handler, and a new record copier.
  - `openbroker-tck`: `OpenBrokerTck`, `MessagingTck` and `TckEnvironment`.
- **Documents:** ADR-0044.
