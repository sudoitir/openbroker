## Why

Encoding a record to produce it registers a schema as a side effect: the driver derives a schema from the values and registers it under the subject. A caller that only wants bytes changes the registry, can create a subject nobody intended, and can widen a schema by the shape of one record. A preview of an encode could not be a preview.

## What Changes

- **BREAKING** `SchemaCatalog.encode(serdeName, subject, record)` is replaced by `encode(serdeName, subject, options, record)`, which returns `Encoded`.
- Encoding reads the schema the subject already holds, the latest version or the one the caller names, and writes the record with it. It never registers a schema, changes compatibility or otherwise writes to the registry.
- A record that does not fit the schema is refused as `INVALID_ARGUMENT` naming the field, and nothing is sent. A subject or version the registry does not have is `NOT_FOUND`.
- Protobuf writes the named message, the first by default, with its message-index framing.
- JSON Schema records are validated against the registered schema before they are framed.
- A Protobuf schema that declares a package can now be read.
- `EncodeOptions` and `Encoded` are new public types. Minor version bump.

## Capabilities

### New Capabilities

- None.

### Modified Capabilities

- `broker-sdk-kafka`: Keys and values decode to the record, and encoding is a new requirement: against a registered schema, writing nothing.

## Impact

`openbroker-kafka` (`SchemaCatalog`, `EncodeOptions`, `Encoded`, `ConfluentSchemaRegistry`, `RecordEncoder`, `SerdeRegistry`), the module's pom and the parent's dependency management (`json-schema-validator`). ADR-0043.
