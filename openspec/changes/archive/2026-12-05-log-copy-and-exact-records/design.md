## Context

`Messages` already has the parts a copy needs:
- `browse(source, scope, BrowseRequest)`, with `Position.AtOffsets`, a page limit and a body cap;
- `send(target, scope, OutboundMessage)`;
- `bulk(subscription, scope, Selection.ById, MessageAction.Copy(target))`.

Artemis declares and implements copy. Kafka refuses it with a reason that conflates three operations.

## Decisions

### D1. The record's headers travel in the extension, exactly

`RecordCodec.message` adds `headers` to the `kafka` extension: an ordered, immutable list of `KafkaHeader(String name, @Nullable Blob value)`, a new public record in `io.github.sudoitir.openbroker.kafka`.
- Every read sets it: browse, consumer, share consumer.
- The neutral headers and properties are still derived from the same headers, as now, so nothing a consumer reads today changes.

**Why the extension:** native data is namespaced (non-negotiable 2), and `copyOf` already carries the extensions. A neutral "raw headers" field would mean nothing on systems whose properties are typed.

### D2. Send writes the read headers when the copy is unchanged

When an outbound message's `kafka` extension holds `headers`, `RecordCodec.record` decodes those headers into neutral headers and properties, exactly as the read path does.
- **They match the outbound message's headers and properties:** it writes the raw list verbatim, in order.
- **They differ:** the caller changed the copy (as the processor's dead-letter path does with `withProperties`), and the message is encoded through the neutral model, as now.

The key, the value and the timestamp (`producedAt`) are written from the message in both cases.

**Why compare instead of a flag:** `OutboundMessage` lives in `openbroker-api` and cannot know about Kafka. A comparison needs no new API, and it can never write stale headers.

### D3. A cut message cannot be copied

`OutboundMessage.copyOf(message)` throws `IllegalArgumentException` when `message.truncated()` is not empty. A caller that wants an exact copy browses with a body cap at least as large as the system's largest message.

### D4. Copy is a verb of a Kafka topic and partition

`KafkaKinds` adds `COPY_MESSAGES` to TOPIC and PARTITION. `bulk(source, scope, ById(refs), Copy(target))` works like this:
- **Source:** a topic or partition, whose refs name partitions and offsets.
- **Target:** a topic, where the key's hash picks the partition, or a partition, which pins it.
- **The copy:** it groups the refs by partition, browses each from its lowest offset, and sends `copyOf` for each listed offset through the driver's idempotent producer, awaiting every acknowledgement.
- **The outcome:** `BulkOutcome` reports what was copied. A ref whose offset no longer holds a record (retention, compaction, a transaction marker) is `notDone`, with that reason.
- **Limits:** more than 1,000 refs is `INVALID_ARGUMENT`. `ByFilter` and `All` are `UNIMPLEMENTED`, with the reason that a log copy names its records. A target on another connection is not reachable through `bulk`. A consumer copies across clusters with browse and send (D2), which the TCK proves.

The access probe reports `COPY_MESSAGES` as unknown until a copy settles it. `MOVE_MESSAGES` and `DELETE_MESSAGES` stay unavailable with a new reason:

> A Kafka log is append-only: a record cannot be removed from it, so it cannot be moved or deleted. Copy it to another topic instead, or truncate the log from its start.

### D5. A share group reports its dead-letter topic

The share-group kind's attributes carry `StandardAttributes.DEAD_LETTER`, the topic's resource id text, when the group names `errors.deadletterqueue.topic.name`.
- The setting is read in the listing's batched `describeConfigs` for the page's groups, never one call per group.
- A cluster without share groups, or an account that may not describe group configurations, leaves the attribute out. The listing does not fail.

### D6. The TCK proves both copies

- **`OpenBrokerTck.aCopyLeavesTheSourceAndReproducesTheMessage`**, under `assumeVerb(COPY_MESSAGES)`: sends a message with a key, a binary body and properties, copies it by id, and checks that the source still holds it and the target holds the same body, key and properties.
- **`MessagingTck.aMessageCopiedAcrossTwoConnectionsIsReproducedExactly`**: reads in browse mode on one connection, sends `copyOf` on a second, reads it back, and asks `TckEnvironment.nativeEquals(read, copied)`. That hook compares the body, key and properties by default. The Kafka environment overrides it: it seeds the record with a native producer (duplicate header names, a non-UTF-8 value, a null value) and compares the raw header lists in order.

## Risks

- **Artemis must pass the first case.** Its assertion stays at body, key and properties.
- **Header lists cost memory.** Each read message carries its headers twice, once raw and once neutral. Headers are small next to bodies, and pages are already bounded.

## Alternatives considered

- **A positioned receiver for copies.** `ReceiverOptions` has no start position, and browse already pages from pinned offsets with a body cap.
- **Clearing extensions in `withProperties`.** That would also drop the facts the processor's dead-letter path relies on.
- **Keeping copy unavailable and letting consumers use the native client.** That fails the SDK's purpose for a capability Kafka can honestly offer.
