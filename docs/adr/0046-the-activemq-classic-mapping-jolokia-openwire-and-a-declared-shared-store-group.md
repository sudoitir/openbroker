# ADR-0046: The ActiveMQ Classic mapping: Jolokia, OpenWire and a declared shared-store group

- **Status**: accepted
- **Date**: 2026-12-16
- **Deciders**: Mahdi Amirabdollahi

## Context

ActiveMQ Classic is widely installed, and its only management surface a client can reach is the Jolokia agent in
its web console. Recent releases ship that console locked: bound to the loopback address, admitting only loopback
clients, limited to the `admins` group on 6.x, checking the `Origin` header against a list, and refusing every
management write in `jolokia-access.xml`. Messages move over OpenWire, and one client (`activemq-client` 6.x)
talks to 5.18 and 6.x brokers alike, because OpenWire negotiates down.

High availability on Classic is a shared store: one broker holds the store's lock and serves, the others wait and
open no transport until they hold it. A standby cannot be asked anything, so a pair cannot be discovered. The
client's `failover:` transport hides a loss, replays the connection with the credentials it started with, and
cannot say which broker now serves.

## Decision

- The driver `openbroker-activemq` (system id `activemq`, from 5.18.0) manages a broker through Jolokia only,
  with a client of its own adapted from the Artemis driver's: it sends an `Origin` header, never follows a
  redirect, and bounds every answer. Messages move over OpenWire with `activemq-client` 6.x.
- Management is optional. A missing, local-only, non-admin or origin-refused Jolokia endpoint is an assessment
  with the remedy for its cause, and messages still move.
- The caller declares the nodes, and they are one shared-store group. The data plane dials the node that served
  last and then the others in order, and reports the node that completed the handshake as `servedBy`;
  management uses the first node whose broker answers `Slave=false`. Two nodes serving at once fail
  `FAILED_PRECONDITION`. The driver recovers links itself (ADR-0011) and refuses `failover:`, `discovery:`,
  `vm:` and any OpenWire address that is not `tcp://host:port` or `ssl://host:port`.
- Kinds: `activemq.queue` (a subscription with the message verbs), `activemq.topic` (a destination),
  `activemq.durable-subscription`, `activemq.connection`, `activemq.consumer`, `activemq.producer`. Etags do
  not name an incarnation (ADR-0034).
- Declarations stay honest: deduplication `NONE`; `SystemRetry.NONE`, so the default retry is managed in the
  client; a send to a topic with no subscriber succeeds without `NOT_ROUTED`, since the broker drops it without
  saying so (ADR-0035); object message bodies are opaque bytes, never deserialized, and an object send is refused.
- Notifications poll the queue, topic and consumer listings (`activemq.watch_interval`). Advisory topics may be
  added later, beside polling, not instead of it.
- The Jolokia client stays in the driver. A third driver that needs Jolokia is the trigger to extract a shared
  module.

## Consequences

- A broker with a locked console is still useful: messages move, and the assessment says exactly which file to
  change to open management.
- The caller must declare every node of the group; the driver cannot find a standby.
- Without deduplication, an at-least-once sender that is resent after recovery can duplicate.
- The Jolokia client is a second copy of similar code, kept apart until a third user justifies a module.

## Alternatives considered

- **The client's `failover:` transport**: hides the loss, keeps old credentials across a rotation, bypasses the
  interceptor on recovery, and cannot name the serving broker.
- **A shared Jolokia module**: one more published artifact for two users, and Jackson for every Kafka user if it
  lived in `openbroker-support`. The two clients also differ (`Origin`, broker-name pattern, refusal hints).
- **Advisory topics as the only notifications**: readable only by administrators under the authorization plugin,
  and events are missed while disconnected.
- **Deduplication `SESSION`**: the broker suppresses duplicates by producer id only across its own failover
  transport, which this driver does not use.
- **Naming the driver `activemq-classic`**: a clumsy kind prefix, and the vendor itself publishes `apache/activemq`.
