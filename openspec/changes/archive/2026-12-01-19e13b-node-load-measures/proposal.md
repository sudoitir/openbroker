## Why

A tool that shows a cluster needs to say how loaded each node is. A node description carries a node's version, endpoints and conditions, and no load, so every consumer would have to read each system's management API itself and invent its own units.

## What Changes

- A node description carries optional load measures as metric attributes: memory used and its limit, disk free and its minimum or disk usage and its maximum, file descriptors used and their limit, connection count, and uptime.
- The RabbitMQ and Artemis drivers report the measures their system provides. Kafka reports none.
- A measure a system does not report is absent, never zero.
- Each driver's contract test declares the measures it must report, and every reported measure is checked for being sane.
- No API break: the new keys are constants in `MetricKeys` and the contract test gains a default method. Minor version bump (0.14.0).

## Capabilities

### New Capabilities

- None.

### Modified Capabilities

- `broker-sdk`: A node description carries optional load measures.

## Impact

`openbroker-api` (`MetricKeys`), `openbroker-tck`, `openbroker-rabbitmq`, `openbroker-artemis`. ADR-0041.
