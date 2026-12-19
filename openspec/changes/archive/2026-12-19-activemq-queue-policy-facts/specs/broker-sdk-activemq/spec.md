## ADDED Requirements

### Requirement: A queue reports its flow control, memory limit and browse page size
The driver SHALL set `activemq.producer_flow_control`, `activemq.memory_limit_bytes` and
`activemq.max_browse_page_size` on each `activemq.queue` from the queue MBean's `ProducerFlowControl`,
`MemoryLimit` and `MaxBrowsePageSize`. An attribute the broker does not report SHALL be absent, never zero.

#### Scenario: A queue with a policy
- **WHEN** a queue's MBean reports flow control on, a memory limit of 1,048,576 and a browse page size of 400
- **THEN** its attributes hold `true`, 1048576 and 400

#### Scenario: A broker that omits an attribute
- **WHEN** a queue's MBean reports no `MaxBrowsePageSize`
- **THEN** the queue has no `activemq.max_browse_page_size` attribute

### Requirement: A browse bound uses the browse page size the broker reports
When management reports a queue's browse page size, the driver SHALL use it as the window in a browse bound and SHALL
NOT browse again to infer it.

#### Scenario: A browse bound with a known window
- **WHEN** a browse ends with 400 of 1,000 messages and the queue's browse page size is read as 400
- **THEN** the bound names a window of 400 and the driver does not browse again to measure it
