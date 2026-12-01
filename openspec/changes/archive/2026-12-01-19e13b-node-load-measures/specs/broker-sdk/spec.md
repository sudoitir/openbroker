## ADDED Requirements

### Requirement: A node description carries optional load measures

A node description SHALL carry, as metric attributes, the load a node reports when its system reports it: memory used and its limit, disk free and its minimum or disk usage and its maximum, file descriptors used and their limit, connection count, and uptime. A measure the system does not report, or reports as having no limit, SHALL be absent, never zero. A measure SHALL NOT be negative, and a disk fraction SHALL NOT exceed 1. A measure MAY lie beyond its limit, because a node in alarm does.

#### Scenario: A driver reports a measure

- **WHEN** a node of a system that reports memory is described
- **THEN** its attributes hold memory used and its limit in bytes

#### Scenario: A system does not report a measure

- **WHEN** a node of a system that does not report file descriptors is described
- **THEN** the file descriptor keys are absent from its attributes, and no zero stands in for them

#### Scenario: A node in alarm

- **WHEN** a node reports memory used above its memory limit
- **THEN** both are reported as they are

#### Scenario: A node that is not started

- **WHEN** a standby node that is not started is described
- **THEN** it is described, without load measures, and the description does not fail

#### Scenario: The contract test holds a driver to what it declares

- **WHEN** a driver's contract test declares the measures it must report
- **THEN** the test fails if a serving node lacks one of them
