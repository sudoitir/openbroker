## ADDED Requirements

### Requirement: A group list never fails on a group of another type
The driver SHALL describe a group as a consumer group only when its protocol type is empty or `consumer`, and as a
share or streams group by those groups' own requests. A group of any other protocol type (a Kafka Connect worker's, for
one) SHALL be listed without member details and SHALL NOT fail the listing.

#### Scenario: A cluster with a Kafka Connect worker
- **WHEN** the cluster lists a consumer group, a group with protocol type `connect` and a share group
- **THEN** the consumer and share groups are described and the `connect` group is listed without members
