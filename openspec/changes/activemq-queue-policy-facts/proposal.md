## Why

A queue's policy decides how it behaves under load: whether its producers are slowed, how much memory it may hold, and
how deep a browse can reach. The driver listed none of them, and its browse bound inferred the browse window by
browsing the queue again.

## What Changes

- An `activemq.queue` resource carries three read-only attributes from its MBean: `activemq.producer_flow_control`,
  `activemq.memory_limit_bytes` and `activemq.max_browse_page_size`. An attribute the broker does not report is absent.
- The browse bound uses the read `max_browse_page_size` as the window when management reports it, instead of
  inferring it.

## Capabilities

### Modified Capabilities

- `broker-sdk-activemq`: a queue reports its flow control, memory limit and browse page size.

## Impact

Additive, ActiveMQ Classic driver only; no API change. The queue's size and browse page size are read together.
