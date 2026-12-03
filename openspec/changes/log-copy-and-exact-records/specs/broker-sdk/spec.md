## ADDED Requirements

### Requirement: A copy sent on the same system is exact
`OutboundMessage.copyOf(message)` SHALL carry everything the driver needs to write the message as it was read. A driver SHALL write such a copy, sent through a sender of the same system and left unchanged, with the body, the key, the production time and the native headers or properties exactly as read. `copyOf` SHALL refuse a message whose body was cut.

#### Scenario: A copy across two connections
- **WHEN** a message is read in browse mode on one connection and `copyOf` it is sent through a second connection of the same system
- **THEN** the message read back on the second connection equals the first in body, key, production time and native headers

#### Scenario: A cut message
- **WHEN** `copyOf` is called on a message browsed with a body cap smaller than its body
- **THEN** it is refused, and nothing is sent

### Requirement: The TCK proves message copies
The TCK SHALL check that a copy by id leaves the source and reproduces the message, for every kind that declares `COPY_MESSAGES`. The messaging TCK SHALL check that a message copied across two connections of the same system is reproduced exactly, through an environment hook that compares native data.

#### Scenario: A kind that copies
- **WHEN** the TCK runs against a kind that declares `COPY_MESSAGES`
- **THEN** a message copied by id is still on the source and is on the target with the same body, key and properties
