# ADR-0049: A node reports its message store quota apart from its disk

- **Status**: accepted
- **Date**: 2026-12-16
- **Deciders**: Mahdi Amirabdollahi

## Context

Some systems give a node's message store a quota of its own. ActiveMQ Classic blocks or refuses persistent
publishers when its store reaches `StoreLimit`, and NATS JetStream refuses writes at a stream or account's maximum
storage, whatever the disk holds. The SDK's disk keys (`NODE_DISK_USAGE`, `NODE_DISK_FREE`) describe the disk
under the node, so a full quota on an empty disk would read as healthy. The Classic driver reported no load at all.

## Decision

- `MetricKeys` gains `NODE_STORE_USED` and `NODE_STORE_LIMIT`, in bytes: what the message store holds against the
  quota at which the node blocks or refuses persistent publishers. A system without such a quota leaves them out.
- Memory keeps its existing keys, whose definition (the system's own flow-control measure) fits Classic's
  `MemoryLimit`.
- Classic's temporary store, which spools non-persistent messages that no longer fit in memory, has no counterpart
  elsewhere, so it is reported under the driver's prefix as `activemq.node.temp_store.used|limit`
  (`ActiveMqMetricKeys`).
- Classic reports usage as a whole percentage of each limit, so used bytes are the limit times that percentage and
  are marked estimates. A limit of zero or less means none and leaves both keys out.

## Consequences

- A tool can warn that a node's store or memory nears its limit on Classic, through the neutral keys.
- Additive: released as a minor version while `0.x`.
- Used bytes are within one percent of the limit, which is precise enough for a threshold and not for accounting.

## Alternatives considered

- **Reuse the disk usage fraction**: it would tell a caller the disk is full when only the quota is, and miss the
  reverse.
- **A neutral temporary store key**: no second system has the concept; a neutral name would be shaped by one system.
- **Report only percentages**: the other load keys are bytes against a limit, and a caller compares like with like.
