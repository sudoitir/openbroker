## MODIFIED Requirements

### Requirement: Keys and values decode to the record

The driver SHALL decode a key or value that carries a schema id into the record, for Avro, Protobuf and JSON Schema, and SHALL encode a record with the same serde as set out in "Encoding writes against a registered schema". A custom serde SHALL be a named binding on a topic's key or value and SHALL NOT replace those three types. A key or value with no schema, an id the registry does not have, or a serde the installation cannot run SHALL be returned undecoded with the reason, and the driver SHALL NOT invent fields.

#### Scenario: A record with a schema id

- **WHEN** a caller browses a value that carries a schema id the registry has
- **THEN** the value is the decoded record

#### Scenario: An unknown schema id

- **WHEN** a caller browses a value whose schema id the registry does not have
- **THEN** the value is undecoded with the reason, and no fields are invented

#### Scenario: A produced record reads back

- **WHEN** a caller produces a record with a subject and a serde, and then browses it
- **THEN** the browsed value is that record

#### Scenario: A custom serde cannot run

- **WHEN** a topic's value is bound to a custom serde the installation cannot run
- **THEN** the value is undecoded with the reason

#### Scenario: A serde named as a Java class is refused

- **WHEN** a caller decodes a payload with a serde named as a Java class
- **THEN** nothing is decoded and the reason is that the serde is not registered

#### Scenario: A tombstone has no schema id

- **WHEN** a caller decodes a tombstone
- **THEN** the value is undecoded with the reason no-schema-id, and it is not an empty record

## ADDED Requirements

### Requirement: Encoding writes against a registered schema

The driver SHALL encode a record against a schema already registered under the subject, its latest version or a version the caller names, so that decoding the bytes returns the record. It SHALL refuse a record that does not fit that schema, naming the field, and SHALL NOT register a schema, change a compatibility level, or otherwise write to the registry while encoding.

#### Scenario: Encode against the latest version

- **WHEN** a caller encodes a record for a subject that holds several versions, naming no version
- **THEN** the record is written with the latest version's schema, and the result names that version and its schema id

#### Scenario: Encode against a named version

- **WHEN** a caller encodes a record and names version 1 of a subject whose latest version is 2
- **THEN** the record is written with version 1's schema, and the result names version 1

#### Scenario: A record that does not fit is refused

- **WHEN** a caller encodes a record with a field the schema does not have, a missing required field, or a value of the wrong type
- **THEN** the call is refused as INVALID_ARGUMENT naming the field, and nothing is sent

#### Scenario: Encoding registers nothing

- **WHEN** a caller encodes a record, whether it succeeds or is refused
- **THEN** the subject's version list, its compatibility level and the registry's subjects are unchanged, and the driver has made no write request

#### Scenario: An unknown subject or version

- **WHEN** a caller encodes a record for a subject the registry does not have, or names a version the subject does not have
- **THEN** the call is refused as NOT_FOUND, and no schema is registered

#### Scenario: A Protobuf schema with several messages

- **WHEN** a caller encodes a record for a Protobuf schema that declares several messages, naming one
- **THEN** that message is written with its message-index framing, and naming none writes the first message

#### Scenario: A JSON Schema record is validated

- **WHEN** a caller encodes a record that violates the registered JSON schema
- **THEN** the call is refused as INVALID_ARGUMENT naming the field
