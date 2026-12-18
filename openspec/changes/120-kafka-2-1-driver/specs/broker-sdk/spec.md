## ADDED Requirements

### Requirement: An unavailable capability may say what stands in the way
An `Assessment` of an unavailable capability SHALL carry an optional cause: `VERSION` (only an upgrade provides it), `MODE` (the system runs in a mode that lacks it) or `CONFIGURATION` (a setting an operator can change provides it). A driver SHALL set it when it can say, and the reason and remedy SHALL still name the release or setting.

#### Scenario: A capability the software is too old for
- **WHEN** a consumer reads an assessment of a capability that the connected software is too old to serve
- **THEN** its status is unavailable, its cause is `VERSION`, and its reason names the release that has it

#### Scenario: A driver that cannot say
- **WHEN** a driver reports an unavailable capability without a cause
- **THEN** the cause is empty and nothing else changes
