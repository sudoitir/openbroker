## Context

See ADR-0041. The measures are metric attributes on `NodeDescription.attributes()`, filled by each driver from the read it already makes, with one addition: Artemis reads its measures in the same batched request as the HA attributes, answered on their own.

## Decisions

- Keys and units: see ADR-0041. A limit of "none" is absent.
- RabbitMQ: `NodeLoad.put` maps `mem_used`, `mem_limit`, `disk_free`, `disk_free_limit`, `fd_used`, `fd_total` and `uptime` (milliseconds, reported in seconds) from `/api/nodes`. A field that is not a non-negative number leaves its measure absent.
- Artemis: `JolokiaClient.readBrokerAttributeSets` sends the HA read and the load read as one batch, and `NodeLoad.put` maps `AddressMemoryUsage`, `GlobalMaxSize`, `DiskStoreUsage`, `MaxDiskUsage`, `ConnectionCount` and `UptimeMillis` (names checked against the 2.33.0 and 2.57.0 management interface). `MaxDiskUsage` is a percentage and is reported as a fraction.
- TCK: `aNodeReportsItsLoadOrLeavesItOutAndNeverReportsANegative` runs for every driver; `everyServingNodeReportsTheLoadTheDriverDeclares` runs when `TckEnvironment.nodeMeasures()` is not empty.

## Risks / Trade-offs

- The Artemis wire shape changes from one read of seven attributes to one batch of two reads; a node still costs one request and one permit, and `WireShapesTest` pins the new shape.
- The Artemis disk figures depend on the broker's disk monitor, so its contract test does not require them.
