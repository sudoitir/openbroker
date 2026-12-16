## ADDED Requirements

### Requirement: A node reports its message store quota apart from its disk

A node description SHALL carry the bytes its message store holds and the quota at which the node blocks or refuses persistent publishers, as `NODE_STORE_USED` and `NODE_STORE_LIMIT`, when its system has such a quota. A system without one SHALL leave both out. A measure derived from a whole percentage SHALL be an estimate.

#### Scenario: A system with a store quota

- **WHEN** a node of a system whose message store has a quota is described
- **THEN** its attributes hold the store used and its quota in bytes, apart from any disk measure

#### Scenario: A system without a store quota

- **WHEN** a node of a system with no message store quota is described
- **THEN** neither store key is in its attributes
