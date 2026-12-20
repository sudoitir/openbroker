## ADDED Requirements

### Requirement: A by-id action reports each id the broker did not act on

A by-id move, copy, delete, retry or dead-letter SHALL count an id as done only when the broker answers `true` for it.
An id the broker answers `false` for SHALL be listed in the outcome's not-done messages, and the not-done reason SHALL
name the action and why the broker may have declined (for a retry: it no longer holds the message, or the message
carries no original address). A refusal whose error text is empty SHALL name the HTTP status instead.

#### Scenario: Retrying a message with no original address

- **WHEN** two messages are retried by id and the broker answers `true` for one and `false` for the other
- **THEN** the outcome is one done, the other id is listed as not done, and the reason says the broker did not retry it

#### Scenario: Every id declined

- **WHEN** every id of a retry is answered `false`
- **THEN** the outcome is zero done with every id listed as not done and a reason, and no exception is thrown

#### Scenario: An empty refusal

- **WHEN** the agent refuses a by-id operation with status 500 and an empty error text
- **THEN** the failure's message names status 500
