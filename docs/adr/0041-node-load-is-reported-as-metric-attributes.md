# ADR-0041: Node load is reported as metric attributes

- **Status**: accepted
- **Date**: 2026-12-01
- **Deciders**: Mahdi Amirabdollahi

## Context

A tool that shows a cluster wants to say how loaded each node is: how much memory it holds against the point where it slows, pages or blocks publishers, how much disk it has, how many file descriptors and connections it uses, and how long it has been up. A NodeDescription carries a node's version, endpoints, conditions and native attributes, and no load. Every system reports some of it, in its own words and units: RabbitMQ in bytes and milliseconds from its management API, Artemis as broker attributes with limits of −1 for none, Kafka not at all.

Adding a field to NodeDescription for each figure would give a record that is mostly empty for any one system and changes whenever a driver learns a new figure.

## Decision

- Load is reported as metric attributes on `NodeDescription.attributes()`, under the keys in `MetricKeys`: `openbroker.node.memory.used|limit`, `.disk.free|free_limit`, `.disk.usage|usage_limit`, `.file_descriptors.used|limit`, `.connection.count` and `.uptime`. Units are UCUM: bytes, a fraction from 0 to 1, a count, seconds. No new type.
- "Memory" is the figure the system compares against its own flow-control limit, not the process size. That reads right for RabbitMQ's memory watermark and Artemis's global maximum size, and for any system that slows producers on memory.
- A measure the system does not report is **absent**, never zero. A limit of "none" (−1 in Artemis) is absent, not a number.
- A measure may sit past its limit: memory in alarm is above its limit, and free disk in alarm is below its limit. The TCK therefore checks only that a measure is not negative and that a fraction is at most 1, never that used stays under the limit.
- The RabbitMQ driver fills the keys from the node list it already reads. Connections are not in that list, so RabbitMQ reports no connection count.
- The Artemis driver reads its keys in the same request as the node's HA state, as one batch of two reads, and the load answer stands alone. Several of the attributes are refused by a broker that is not started, and the HA state must still describe a standby node: a refused load answer leaves the measures absent and fails nothing. A node still costs one request and one permit. Load is reported only for a node that is started.
- Each driver's contract test declares the measures it must report (`TckEnvironment.nodeMeasures()`, empty by default). A measure a node does report is always checked.
- Kafka reports none: its administration API has no node resource figures.

## Consequences

- A consumer reads load with `node.attributes().get(MetricKeys.NODE_MEMORY_USED)` and treats an empty result as "not reported".
- A new system or a new figure adds keys or fills existing ones, and changes no type. The change is additive, so the version is a minor bump while 0.x.
- Disk is two pairs because systems report one or the other: free bytes against a minimum, or a used fraction against a maximum. Both are kept, and neither is converted into the other, because the capacity needed to do so is not reported.

## Alternatives considered

- **Typed fields on NodeDescription.** Rejected: mostly empty per system, and every new figure changes a public record.
- **Native attributes only (`rabbitmq.mem_used`, `artemis.address_memory`).** Rejected: every consumer would need a table per system to draw one bar.
- **Fold the Artemis attributes into the HA read itself.** Rejected: a broker that is not started refuses some of them, which would fail the whole read and make a standby node fail to describe.
- **A second request per node for the load.** Rejected: it doubles the requests a node costs, which the driver keeps to one, and its refusal needs its own error handling. A batch keeps one request with independent answers.
- **Report zero for an unreported figure.** Rejected: an absent number read as zero is the most dangerous misreading, and honest results are a non-negotiable.
