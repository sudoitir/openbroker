## Why

On a cluster that also runs Kafka Connect, listing consumer groups failed. The cluster files a Connect worker's group
under the classic type with its own protocol type, and the driver asked for a consumer-group description of it, which
the cluster refuses. One such group made the whole listing fail.

## What Changes

- A classic-protocol group whose protocol type is neither empty nor `consumer` is listed but not described as a
  consumer group: it has no members, assignor or coordinator attributes, and it is no subscription.
- Consumer, share and streams groups are described by their own requests, as before.

## Capabilities

### Modified Capabilities

- `broker-sdk-kafka`: a group list survives groups of other systems.

## Impact

Bug fix in the Kafka driver; no API change.
