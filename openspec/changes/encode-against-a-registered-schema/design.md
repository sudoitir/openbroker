## Context

`encode` derived a schema from a record's values and registered it. That makes encoding a write, ties a subject's schema to whichever record came first, and cannot say a field is wrong because the record defines the schema. Confluent's serializers have the same switch: with `auto.register.schemas=false` and `use.latest.version=true` they serialize against what the registry holds.

## Decisions

- **The registry is the authority.** The driver reads `GET /subjects/{subject}/versions/{latest|n}` and writes with the schema it returns. No other request is made. See ADR-0043.
- **One result type.** `Encoded` carries the bytes with the schema id, subject, version, type, Protobuf message and whether the record was validated, so a caller can show what was written without a second read. The bytes are copied and never printed.
- **Avro** is built from the registered schema recursively (records, arrays, maps, unions with null, enums, bytes and fixed from bytes or base64) and written with `GenericDatumWriter`. Numbers widen only where no value is lost. A field the schema lacks or a required field the record lacks is refused with its path.
- **Protobuf** builds a `DynamicMessage` from the registered descriptor. The message is chosen by full name, searching nested types, and defaults to the first. The framing is the Confluent one: the message-index list, with the shorthand 0 for the first message. An unknown field is refused with its name.
- **JSON Schema** is validated with `com.networknt:json-schema-validator` 3.x, the line built on Jackson 3. It fetches no remote schema by default, which stays so.
- **A serde that does not match the subject's schema type** is `INVALID_ARGUMENT`.
- The value-derived schema code (`SerdeRegistry.schemaOf` and its helpers) is removed.

## Risks

- A JSON Schema `pattern` is a regular expression from the registry; the validator does not bound it. The registry is the operator's own, as it is for every other read here.
- Protobuf schemas with imports are still refused. A package declaration is removed before the schema is read, so a type referred to by its package-qualified name is not resolved.
