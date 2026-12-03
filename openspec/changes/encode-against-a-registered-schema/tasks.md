## 1. API and driver

- [x] 1.1 Add `EncodeOptions` and `Encoded`, and replace `SchemaCatalog.encode`. Check: `RegisteredEncodeTest` compiles and passes.
- [x] 1.2 Read the registered version and encode against it for Avro, Protobuf and JSON Schema; remove the value-derived schema code. Check: `RegisteredEncodeTest`, `SchemaSerdeTest`.
- [x] 1.3 Check that encoding issues only GET requests. Check: `RegisteredEncodeTest.encodingNeverWritesToTheRegistry`.
- [x] 1.4 Update `SchemaRoundTripIT` to register first and to assert the version list is unchanged. Check: compiles; CI runs it against a real registry.

## 2. Documents

- [x] 2.1 ADR-0043 and the `broker-sdk-kafka` delta.
