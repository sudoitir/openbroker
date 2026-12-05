# ADR-0044: A log copies records exactly and never moves or deletes them

- **Status**: accepted
- **Date**: 2026-12-03
- **Deciders**: Mahdi Amirabdollahi

## Context

The Kafka driver declared per-message move, copy and delete unavailable, with one reason for all three: a log does not delete single records. That reason holds for move and delete, which remove a record from its source. It does not hold for copy, which writes a new record to another topic and leaves the source as it was.

Copying through the SDK was not exact either:
- **Headers changed on the way through.** The codec reads a record's headers into the neutral model, where duplicate names collapse, null values become empty, and UTF-8 bytes become text. Sending `OutboundMessage.copyOf` wrote headers rebuilt from that model.
- **A cut body went through.** A message browsed with a body cap could be copied with its body cut.

Separately, share groups can name a dead-letter topic that the broker writes to, but the driver did not report it.

## Decision

- **Copy is declared on a log.**
  - Kafka topics and partitions declare `COPY_MESSAGES`.
  - `bulk(source, ById, Copy(target))` copies records named by partition and offset, at most 1,000 per call, within one connection.
  - An offset that no longer holds a record is reported as not done.
  - A selection by filter or of everything is refused, because a log copy names its records.
- **Move and delete stay unavailable.** Their reason covers only them, and points to copy and truncate.
- **The read headers travel in the extension.** A Kafka message carries its record's headers exactly as read, in the `kafka` extension under `headers`, as a list of `KafkaHeader(name, value)`.
- **An unchanged copy is written as read.** Send writes those headers verbatim when the copy's neutral headers and properties still match what they decode to. Otherwise the copy was changed, and it is encoded through the neutral model.
- **`copyOf` is a contract for every driver.** A copy sent unchanged through a sender of the same system is written as it was read. `copyOf` refuses a message whose body was cut.
- **Copies across connections use browse and send.** That path is proved by a TCK case with a native-data hook.
- **A share group reports its dead-letter topic.** It is reported as `StandardAttributes.DEAD_LETTER`, read in the listing's batched configuration read. The setting is the group's dynamic configuration `errors.deadletterqueue.topic.name` (default empty), from KIP-1191: share group dead-letter queues arrive in Kafka 4.4 and work once the `share.version` feature is at level 2 (checked with the Kafka documentation through ctx7). A cluster that does not know the setting, or an account that may not describe group configurations, leaves the attribute out and the listing does not fail.
- **The TCK reaches native data through two hooks.** `TckEnvironment.nativeEquals(read, copied)` compares body, key and properties by default and is overridden to compare native data. `TckEnvironment.seedNativeMessages` lets a driver write records a neutral send cannot, such as a repeated header.

## Consequences

- Consumers can copy records between topics, and between clusters of the same system, without the native client, and the copy is byte-exact.
- Every read Kafka message carries its headers twice: raw in the extension, and neutral. Headers are small next to bodies.
- A caller that browsed with a small body cap must browse again with a larger one before copying.
- Consumers can find a cluster's broker-declared dead-letter topics.

## Alternatives considered

- **Keep copy unavailable.** That sends consumers to the native client for something a log can honestly do.
- **A positioned receiver for copies.** Browse already pages from pinned offsets with a body cap, and adding a receiver position would change a public record for no gain.
- **A flag on `OutboundMessage` that marks an unchanged copy.** The API module cannot know about Kafka. Comparing the decoded headers can never write stale headers.
- **Clearing extensions when a copy is changed.** That would drop the facts the processor's dead-letter path reads.
