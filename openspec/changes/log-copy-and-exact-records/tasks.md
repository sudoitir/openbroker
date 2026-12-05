## 1. Exact records

- [x] 1.1 `KafkaHeader` and `headers` in the `kafka` extension on every read. Check: `RecordCodecTest`.
- [x] 1.2 Send writes the read headers verbatim when the copy is unchanged, and encodes afresh otherwise. Check: `RecordCodecTest` (`anUnchangedCopyWritesTheHeadersItWasReadWith`, `aChangedCopyIsEncodedAfresh`).
- [x] 1.3 `OutboundMessage.copyOf` refuses a cut message. Check: `OutboundMessageTest`.

## 2. Copy on a log

- [ ] 2.1 TOPIC and PARTITION declare `COPY_MESSAGES`; `bulk(ById, Copy)` copies within a connection, capped at 1,000, refusing `ByFilter` and `All`, reporting gone offsets as not done. Check: a module test for the copier, plus `KafkaResourcesIT` updated (CI).
- [ ] 2.2 The access probe: copy unknown, move and delete unavailable with the new reason. Check: `KafkaAccessTest`.

## 3. Dead letters of share groups

- [ ] 3.1 The share-group kind reports `DEAD_LETTER` from a batched configuration read. Check: a module test.

## 4. TCK

- [ ] 4.1 `aCopyLeavesTheSourceAndReproducesTheMessage` and `aMessageCopiedAcrossTwoConnectionsIsReproducedExactly`, `TckEnvironment.nativeEquals`, and the Kafka override. Check: compiles; CI runs it on Kafka and Artemis.

## 5. Documents

- [ ] 5.1 ADR-0044 and the deltas in `broker-sdk` and `broker-sdk-kafka`.
