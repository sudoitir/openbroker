## 1. Decisions and baseline
- [x] 1.1 Proposal, design (with the seam), specs
- [x] 1.2 Baseline: every module at `0.18.0-SNAPSHOT`, `openbroker.previous.version` 0.17.0, rabbitmq's stale `japicmp.skip` removed

## 2. A: module skeleton (foundation)
- [x] 2.1 `openbroker-activemq` pom, root pom (module, `activemq.version`, Sonar paths), BOM entry
- [x] 2.2 `ActiveMqDriver`, `ActiveMqKinds`, `ActiveMqOptions`, `ActiveMqRemedies`, `ActiveMqFilters`, ServiceLoader file
- [x] 2.3 The seam: root `internal` types and the lane stubs with their final constructors
- [x] 2.4 `TestBroker` and `TestPki`: opened Jetty, an admin and a restricted account, a TLS acceptor
- [x] 2.5 CI: verify and chaos legs on `apache/activemq:5.18.7` and `6.4.0`, coverage upload

## 3. D: API (foundation)
- [x] 3.1 `BrowsePage.bound` and `BrowseBound`, `BrowsePageTest`

## 4. B: Jolokia client (Jolokia lane)
- [x] 4.1 `internal.jolokia`, `JolokiaRequest`, `JolokiaResponse`, `FixtureServer`, `JolokiaClientTest`

## 5. C: OpenWire plumbing (OpenWire lane)
- [x] 5.1 `internal.openwire`: `Endpoints`, `OpenWireTls`, `Bodies`, `MessageCodec`, `LinkErrors`, with `BodiesTest`, `EndpointsTest`, `OpenWireTlsTest`

## 6. F and G: nodes, access, resources, operations (Jolokia lane)
- [x] 6.1 F: nodes, access and cluster, `ActiveMqAccessTest`, `ClusterTest`
- [x] 6.2 G: resources and operations, `QueueAdmin`, `ListRowsTest`, `ActiveMqOperationsTest`

## 7. H and I: messaging (OpenWire lane)
- [x] 7.1 H: transport, sender, receiver and lanes, `ActiveMqTransportCapabilitiesTest`, `ActiveMqMessagingTckIT`
- [x] 7.2 I: browse, count and bulk, `BrowseWindowTest`, `ActiveMqBrowseIT`

## 8. J, K, L: integration
- [x] 8.1 J: `ActiveMqTckIT`, `ActiveMqManagementLockedIT`, `ActiveMqTlsIT`, `ActiveMqSurfaceTest`
- [x] 8.2 K: `ChaosBroker` and `ActiveMqChaosIT` (OpenWire lane); compiled, not run locally: the CI chaos leg runs it
- [x] 8.3 L: polling notifications (Jolokia lane)
Deferred out of this change: M, advisory push notifications (slips first). Polling is the only stream; see design.md, As built.

## 9. N: docs and release
- [x] 9.1 ADR-0046, ADR-0047, ADR-0048 (supersedes ADR-0009), ADR index
- [x] 9.2 README systems table and Classic section, `CLAUDE.md`, `docs/writing-a-driver.md`, `release.yml` comment
- [x] 9.3 CI green on every leg, review passed, archive; release 0.18.0 follows the merge
