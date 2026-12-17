# kafka-client-quotas Specification

## Purpose
Defines the client quota facet of the Apache Kafka driver: reading quotas, previewing a change with what it does to every entity it reaches, and applying it on an etag. Native Kafka behaviour, reached through `unwrap(ClientQuotas.class)`; see ADR-0050.

## Requirements

### Requirement: Client quotas are a Kafka facet with a capability

The driver SHALL offer `ClientQuotas` through `ClusterConnection.unwrap` and the capability `kafka.client-quotas`. The capability SHALL be unavailable, with the reason, when the brokers do not serve DescribeClientQuotas and AlterClientQuotas, or when the account may not describe quotas. It SHALL be unknown when no answer could be had. A definite answer SHALL be kept until the connection is reconfigured, and an unknown one SHALL be asked again.

#### Scenario: A cluster that serves the quota APIs

- **WHEN** a caller reads the capability on a Kafka 4.x cluster
- **THEN** it is available

#### Scenario: A cluster that does not serve them

- **WHEN** the brokers' API table has no DescribeClientQuotas
- **THEN** the capability is unavailable and the reason names the two APIs

### Requirement: Quotas are listed by entity

The driver SHALL list the quotas of a cluster as entities with their limits, each limit by Kafka's own key. An entity SHALL be a user, a client id, both, or an IP address, and a part with no name SHALL be the default for its type. An IP part SHALL NOT combine with another. A filter SHALL select by entity type and, with it, by name.

#### Scenario: A user quota

- **WHEN** a caller sets `producer_byte_rate` for user app and lists with a filter on user app
- **THEN** one entity is returned, user app, with that limit

#### Scenario: A filter by type

- **WHEN** a caller lists with a filter on client id
- **THEN** no entity that has no client-id part is returned

#### Scenario: An IP quota alone

- **WHEN** a caller builds an entity from an IP part and a user part
- **THEN** it is refused

### Requirement: A quota change is previewed without writing

The driver SHALL preview setting and removing limits for one entity by asking the cluster to validate the change, and SHALL write nothing. The preview SHALL carry the changed limits before and after, an etag over every quota on the cluster, whether the cluster would accept it, what it refused, and whether the change holds the entity to a tighter effective limit for any key (a lower one, a cap where there was none, or the loss of the limit that held it), judged by the limit that holds it before and after, not by its own row. It SHALL name every entity with a quota of its own whose effective limit changes, with the limit before, the limit after and the entity whose row now supplies it. The first row that sets a key SHALL hold an entity, most specific first, in Kafka's documented order: user and client id, user and the default client id, user, default user and client id, default user and default client id, default user, client id, default client id. A change that sets nothing SHALL be refused.

#### Scenario: Nothing is written

- **WHEN** a caller previews a limit for a new user
- **THEN** the cluster has no quota for that user afterwards, and the preview counts one entity

#### Scenario: A lowered limit

- **WHEN** a caller previews a lower `producer_byte_rate` for a user that has one
- **THEN** the preview says it lowers, and names the user with the limit before and after

#### Scenario: A cap below a default

- **WHEN** a caller previews a user limit below the default user limit, for a user with no quota of its own
- **THEN** the preview says it lowers

#### Scenario: A cap where there was none

- **WHEN** a caller previews a first limit for a user and no default applies
- **THEN** the preview says it lowers

#### Scenario: A removed limit

- **WHEN** a caller previews removing the only limit of a key
- **THEN** the preview says it lowers, and the entity's limit after is empty with no source row

#### Scenario: A row with its own limit is not moved

- **WHEN** a caller previews a lower user limit and a pair of that user and a client id sets the same key itself
- **THEN** the pair is not among the changed entities

#### Scenario: A default has no count

- **WHEN** a caller previews a limit for the default client id
- **THEN** the estimate is unavailable and says that the cluster cannot list the entities a default covers

### Requirement: A quota change is applied on its etag

The driver SHALL apply a change only while the etag over every quota row matches the preview, and SHALL return the entity's limits read back. A stale etag SHALL be refused with `FAILED_PRECONDITION` and `PRECONDITION_FAILED`, and SHALL write nothing.

#### Scenario: Apply on the preview's etag

- **WHEN** a caller applies a previewed change with its etag
- **THEN** the limits are written and the entity's limits are read back

#### Scenario: A row moved since the preview

- **WHEN** another entity's quota is changed between the preview and the apply
- **THEN** the apply is refused as a stale change and the entity has no quota
