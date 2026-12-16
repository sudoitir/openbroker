## ADDED Requirements

### Requirement: A browse page says when the system bounded it
A `BrowsePage` SHALL carry an optional `BrowseBound`, present when the system ended the page before the
subscription's end for a limit of its own, with the reason and, when the system can be changed, a remedy. A page
that ended because the subscription ended, or because the request's page size was reached, SHALL carry no bound.

#### Scenario: A browse window ends before the queue
- **WHEN** a system stops a browse at its own window while more messages remain
- **THEN** the page's `bound()` holds the reason and the remedy that widens the window

#### Scenario: A page that the request ended
- **WHEN** a page ends because it holds the number of messages the request asked for
- **THEN** its `bound()` is empty

## MODIFIED Requirements

### Requirement: The SDK is versioned and released on its own
- The SDK SHALL follow Semantic Versioning, `0.x` until the first stable release, and SHALL be released to Maven Central by a run of the release workflow, never by a pushed tag.
- A binary or source break in the API, outside types marked incubating, SHALL require a new minor version while in `0.x`.
- A consumer's release SHALL never depend on an unreleased SDK version.
- Optional modules (telemetry, Spring Boot) SHALL be versioned and released with the SDK and listed in the BOM; the benchmark module SHALL NOT be published.

#### Scenario: A breaking change in the API
- **WHEN** a pull request removes a public method of `openbroker-api` without raising the minor version
- **THEN** the API compatibility check fails

#### Scenario: The transport leaves incubation
- **WHEN** the transport types change shape and lose the incubating mark
- **THEN** the release raises the minor version

#### Scenario: The starter is aligned
- **WHEN** an application imports the BOM and adds the starter and a driver without versions
- **THEN** all three resolve to the same SDK release

#### Scenario: The optional modules are released with the SDK
- **WHEN** the SDK is released
- **THEN** `openbroker-opentelemetry`, `openbroker-spring-boot-autoconfigure` and `openbroker-spring-boot-starter` are released at the same version and listed in the BOM, and `openbroker-benchmarks` is not published

#### Scenario: A tag pushed by hand
- **WHEN** someone pushes a `vX.Y.Z` tag without running the release workflow
- **THEN** nothing is published
