## Context

See ADR-0041. The measures are metric attributes on `NodeDescription.attributes()`, filled by each driver from the read it already makes, with one exception: Artemis reads its measures apart from the HA attributes and only from a started node.

## Decisions

- Keys and units: see ADR-0041. A limit of "none" is absent.
- RabbitMQ: `NodeLoad.put` maps `mem_used`, `mem_limit`, `disk_free`, `disk_free_limit`, `fd_used`, `fd_total` and `uptime` (milliseconds, reported in seconds) from `/api/nodes`. A field that is not a non-negative number leaves its measure absent.
- Artemis: `NodeLoad.read` asks the broker MBean for `AddressMemoryUsage`, `GlobalMaxSize`, `DiskStoreUsage`, `MaxDiskUsage`, `ConnectionCount` and `UptimeMillis` (names checked against the 2.33.0 and 2.57.0 management interface). `MaxDiskUsage` is a percentage and is reported as a fraction.
- TCK: `aNodeReportsItsLoadOrLeavesItOutAndNeverReportsANegative` runs for every driver; `everyServingNodeReportsTheLoadTheDriverDeclares` runs when `TckEnvironment.nodeMeasures()` is not empty.

## Risks / Trade-offs

- Artemis costs one more small request per started node per description.
- The Artemis disk figures depend on the broker's disk monitor, so its contract test does not require them.
