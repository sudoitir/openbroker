## Why
ActiveMQ Classic is one of the most widely installed message brokers, and the tooling around it is thin: a web
console bound to the local host, a Jolokia agent that recent releases lock down, and no neutral way to read a
cluster, browse a queue or move messages. A Classic driver brings OpenBroker's single vocabulary to these brokers,
and it tests the SDK once more: what the SDK cannot say about Classic is fixed in the SDK, for every driver.

## What Changes
- A new driver module, `openbroker-activemq` (system id `activemq`, "Apache ActiveMQ Classic", supported from
  5.18.0), found through `ServiceLoader`. It manages a broker through its Jolokia agent and moves messages over
  OpenWire with `org.apache.activemq:activemq-client` 6.x, which serves 5.18 and 6.x brokers alike.
- Management is optional. A missing, local-only, non-admin or origin-refused Jolokia endpoint becomes an assessment
  with a remedy, and sending, receiving and browsing still work over OpenWire.
- The declared nodes are one shared-store group. The driver dials the node that served last and then the others in
  order, names the serving node in `LinkEvent.servedBy`, and recovers a lost link itself (no `failover:`
  transport). Two nodes that serve at once fail `FAILED_PRECONDITION`.
- Kinds: `activemq.queue` (a subscription with the full message verbs), `activemq.topic` (a destination),
  `activemq.durable-subscription`, `activemq.connection`, `activemq.consumer` and `activemq.producer`.
- Browse reads a queue from its head through an OpenWire queue browser, up to where the broker ends it
  (`maxBrowsePageSize`), and says so when that window ended before the queue did.
- Message actions by id report each message not done; actions by filter use the broker's matching operations.
- Honest declarations: deduplication `NONE`, system retry `NONE` (the default retry is managed in the client), a
  send to a topic with no subscriber succeeds, and object message bodies are never deserialized.
- Notifications by polling the queue, topic and consumer listings (`activemq.watch_interval`).
- **BREAKING (SDK)**: `BrowsePage` gains a component `Optional<BrowseBound> bound`, so a page can say that the
  system, not the end of the subscription, ended it, and what to change. The three-argument constructor stays;
  a record deconstruction pattern `BrowsePage(var m, var n, var t)` must add the fourth component.
- The release requirement of `broker-sdk` is aligned with how releases run today: a run of the release
  workflow, not a pushed tag.
- The build baseline moves to `0.18.0-SNAPSHOT`, and the API check compares against the released `0.17.0`.

## Capabilities
### New Capabilities
- `broker-sdk-activemq`: the ActiveMQ Classic driver.
### Modified Capabilities
- `broker-sdk`: a browse page says when the system bounded it; the SDK is released by a workflow run.

## Out of scope
- Networks of brokers, virtual topics and composite destinations, editing `activemq.xml`, store administration.
- Advisory-topic notifications if the work overruns (polling covers both notification cases of the TCK).
- Deduplication `SESSION`, which Classic keeps only across its own failover transport.
- Spring Boot support for the new driver.

## Impact
- Drivers touched: none changes behaviour. Every driver still builds `BrowsePage` with three arguments.
- API: `BrowsePage` (record shape), new `BrowseBound` (`@Incubating`). Released as a minor version (0.18.0).
- Build: root pom and BOM (the new module, `activemq.version`), every module version, CI legs on
  `apache/activemq:5.18.7` and `apache/activemq:6.4.0` (verify and chaos), coverage wiring.
- Docs: ADR-0046 (the Classic mapping), ADR-0047 (browse bounds), ADR-0048 (how releases run, superseding
  ADR-0009), README, `CLAUDE.md`, `docs/writing-a-driver.md`.
