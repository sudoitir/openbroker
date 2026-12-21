# ADR-0053: Libraries shared with Spring Boot are built on the versions it manages

- **Status**: accepted
- **Date**: 2026-12-21
- **Deciders**: Mahdi Amirabdollahi

## Context

The drivers were built on Jackson 3.3, amqp-client 5.38 and OpenTelemetry 1.69. An application on Spring Boot 4.2 runs
them on what Boot manages: Jackson 3.1, amqp-client 5.37 and OpenTelemetry 1.68. A library promises that code built on
an older minor version runs on a newer one, not the reverse. One call to a method added in between would compile, pass
every test here and fail in the application with `NoSuchMethodError`.

Boot stays on Jackson 3.1 on purpose: it is the long-term support line, and 3.2 and 3.3 are not.

## Decision

Jackson, amqp-client and the OpenTelemetry API are built and tested on the version the newest Spring Boot manages. They
move with the Boot version in `openbroker-spring-boot-autoconfigure`, never alone; Dependabot proposes only their
patch releases.

The Kafka and Artemis clients already match Boot. The ActiveMQ Classic client stays ahead of it, because the driver is
built on 6.4: an application on Boot has to raise `activemq.version`.

## Consequences

- An application that runs newer minor versions keeps working, which is the direction those libraries support.
- A feature of a newer minor version waits until Boot manages it.
- An advisory fixed only in a newer line is a reason to move ahead of Boot, with a note in the pom.
