## Why

A node's message store can fill its quota long before its disk fills, and a broker then blocks or refuses persistent
publishers. The SDK had no key for that quota, so an ActiveMQ Classic node reported no memory, store or temporary
store load at all, and a tool could not warn before producers stall.

## What Changes

- `MetricKeys` gains `NODE_STORE_USED` and `NODE_STORE_LIMIT` (`openbroker.node.store.used|limit`, bytes): what a
  node's message store holds against the quota at which it blocks or refuses persistent publishers.
- The ActiveMQ Classic driver reports memory used and its limit, store used and its quota, and, under its own
  prefix, the temporary store (`ActiveMqMetricKeys.TEMP_STORE_USED|LIMIT`), from the broker MBean. Used bytes are
  derived from a whole percentage, so they are estimates. A limit of zero leaves both keys out.
- The contract test checks the store keys for negatives, and the Classic driver declares the measures it reports.
- The build baseline moves to 0.19.0-SNAPSHOT against 0.18.0, and the Classic module joins the API check.

## Capabilities

### Modified Capabilities

- `broker-sdk`: a node reports its message store quota apart from its disk (added requirement).
- `broker-sdk-activemq`: a node reports memory, store and temporary store load.

## Impact

Additive API (two constants, one driver class). ADR-0049. Released as 0.19.0.
