## ADDED Requirements

### Requirement: A node reports its memory, store and temporary store load
The driver SHALL describe each node with the memory limit and memory used, the store quota and store used, and the
temporary store limit and temporary store used that the broker MBean reports. Used bytes SHALL be the limit times
the reported whole percentage, as an estimate. A limit of zero or less SHALL leave both keys of that pair out. The
temporary store SHALL be reported under the driver's own keys, `activemq.node.temp_store.used` and
`activemq.node.temp_store.limit`.

#### Scenario: A node near its store quota
- **WHEN** a node reports a store limit of 2,000,000 bytes and 91 percent of it used
- **THEN** its description holds a store limit of 2,000,000 bytes, exact, and store used of 1,820,000 bytes, as an estimate

#### Scenario: No temporary store limit
- **WHEN** a node reports a temporary store limit of zero
- **THEN** neither temporary store key is in its description
