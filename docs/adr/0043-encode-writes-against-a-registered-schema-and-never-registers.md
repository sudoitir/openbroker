# ADR-0043: Encode writes against a registered schema and never registers

- **Status**: accepted
- **Date**: 2026-12-03
- **Deciders**: Mahdi Amirabdollahi

Amends [ADR-0039](0039-a-serde-is-a-registered-name.md): the serdes and their names stand; what an encode does with the registry changes.

## Context

`SchemaCatalog.encode` derived a schema from the values of the record and registered it under the subject before framing the bytes. Producing a record therefore wrote to the registry. It created subjects, added a version whenever the shape of a record differed, and could not report a wrong field because the record defined the schema. A preview of an encode could not be free of effects.

Confluent's serializers separate the two: with `auto.register.schemas=false` and `use.latest.version=true` they look the schema up and serialize against it, and a record that does not fit fails the serialization.

## Decision

- Encode reads the subject's schema, its latest version or a version the caller names, and writes with it. It issues GET requests only: no registration, no compatibility change, no delete.
- `encode(serdeName, subject, options, record)` returns `Encoded`: the framed bytes, the schema id, subject, version, type, the Protobuf message and whether the record was validated. `EncodeOptions` holds the optional version and the Protobuf message name. The old three-argument method is removed, without a deprecation period, as nothing needs backward compatibility before the first stable release.
- A caller that has no schema registers one first with `register`. A subject or version the registry does not have is `NOT_FOUND`.
- A record that does not fit is `INVALID_ARGUMENT` naming the field's path, and nothing is sent. A serde whose type differs from the schema's is refused the same way.
- **Protobuf**: the message is chosen by full name, searching nested types too, and is the first message when none is named. The payload starts with the Confluent message-index list, with the single byte 0 for the first message. The schema text is read with the schema library's own parser, so a package, comments and qualified type names are read as the language defines them; imports are still refused. Unsigned and fixed-width integer fields accept their full range, and a record that sets two fields of one oneof is refused.
- **JSON Schema**: the record is validated against the registered schema with `com.networknt:json-schema-validator` 3.x (Apache-2.0, on Maven Central, built on Jackson 3 as the other drivers are). It fetches no remote schema in its default configuration, and `validated` is true. A refusal is built from the rule that failed and the field's path, never from the validator's message, which quotes the value; a map key in a path is shown as `[]`. Its YAML reader (`jackson-dataformat-yaml`) is excluded, because registered schemas are JSON. A `pattern` in a registered schema is a regular expression the library does not bound.
- **Avro**: the record is built from the registered schema and written with `GenericDatumWriter`. Numbers widen only where no value is lost, and a missing field takes the schema's default.

## Consequences

- Encoding is free of side effects, so a preview of a produce can encode and change nothing.
- A caller who relied on the first encode creating the subject must register a schema, which is one extra call and an explicit one.
- A schema is now the single judge of a record, so a typo in a field name is an error and not a new schema version.
- The module has one more dependency; its YAML reader is excluded.
- The value-derived schema code is gone.

## Alternatives considered

- **Keep registering.** It keeps the surprising write and the silent schema drift, which is the problem.
- **A separate `registerAndEncode`.** It keeps the write path alive for a rare need that `register` followed by `encode` already covers, and the combined name hides that the registry changes.
- **JSON without validation.** It would frame a record the registered schema rejects, and a consumer that validates would then fail on it. A small validator is worth that.
