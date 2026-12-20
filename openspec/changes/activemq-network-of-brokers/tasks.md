# Tasks

Narrow checks only on a workstation: one test class at a time (`./mvnw -pl <module> -Dtest=<Class> test`); CI runs
the TCK and the ITs against real brokers. Paths are relative to the repo root; `<amq>` is
`openbroker-activemq/src/main/java/io/github/sudoitir/openbroker/activemq`, `<amqt>` its test twin, `<kafka>` is
`openbroker-kafka/src/main/java/io/github/sudoitir/openbroker/kafka/admin`, `<art>` is
`openbroker-artemis/src/main/java/io/github/sudoitir/openbroker/artemis/internal`.

## 1. ActiveMQ Classic: store groups (one implementer: activemq)

- [x] 1.1 Add `ActiveMqOptions.STORE_GROUPS` and its `OptionSpec` to `SCHEMA` (design.md, "the option"); parse it in
  `internal/ClusterContext.index` into an ordered list of groups (group id per design.md) held in `State`, with
  `groupOf(NodeId)` and `groups()`; validate it in `ActiveMqDriver.requireShape` with the two refusals' exact texts.
  Check: `./mvnw -pl openbroker-activemq -Dtest=ActiveMqDriverTest test` with cases for blank, one pair, two pairs,
  whitespace, an unknown node and a node in two groups.
- [x] 1.2 Make `internal/ServingNode` keep one last-served node per group id (`last(group)`, `served(node)` records
  under the node's group, `dialOrder(group nodes)`); `twoServing(first, second, group)` names the group. Check:
  `-Dtest=ServingNodeTest`.
- [x] 1.3 `internal/admin/ActiveMqNodes`: `describe` checks two serving nodes per group only and sets
  `Membership.group` to the node's group id; `members` returns one `ClusterMember` per group. Remove the `GROUP`
  constant. Check: a new `<amqt>/internal/admin/ActiveMqNodesTest` over `FakeBroker`/`Harness` (two independent
  serving nodes pass; a pair with two serving fails naming both; two pairs give two members).
- [x] 1.4 `internal/admin/Cluster`: add `live(deadline, among)` returning one `Management` (or the failure) per group
  among the given nodes, in declared order; `management(deadline, among)` stays for a scope that falls in one group
  and refuses a scope that spans groups with `INVALID_ARGUMENT`. Check: `-Dtest=ClusterTest`.
- [x] 1.5 `ActiveMqResources.read`: whole scope fans out over `live`, rows from every group in one page, outcomes per
  node, a group with no live node `FAILED` for its nodes. Check: `-Dtest=ActiveMqResourcesTest` (network listing; one
  broker down).
- [x] 1.6 `ActiveMqOperations`: node scope runs on that node's group; whole scope previews by summing every group's
  estimate (exact only when all answered) and executes on every group with per-node outcomes. Check:
  `-Dtest=ActiveMqOperationsTest`.
- [x] 1.7 `ActiveMqAdmin.session` and the message paths (`internal/messaging/ActiveMqMessages` `browse`, `bulk`,
  `send`, `connection`, `served`; `Serving.dial`; `ActiveMqTransport`; `OpenWireSession`) take the scope: one shared
  connection per group, dialled within the group; a whole-scope browse or message action on several groups is refused
  with the exact texts of design.md; a whole-scope send dials the last-served group first. Check:
  `-Dtest=ActiveMqAdminTest` and `-Dtest=ActiveMqTransportCapabilitiesTest`.

## 2. ActiveMQ Classic: network bridges and dead-letter names (implementer: activemq)

- [x] 2.1 Add `ActiveMqKinds.NETWORK_BRIDGE`, `NETWORK_CONNECTOR`, `DUPLEX`; register the kind in `internal/admin/Catalog`
  (class `ROUTE`, `LIST` only); read bridges in `ActiveMqResources` (one search and one batched read per live node,
  both connector types) and map them in `ListRows` (design.md, "network bridges"). Check: `-Dtest=ListRowsTest` with a
  recorded Jolokia answer for a bridge.
- [x] 2.2 One rule for dead-letter queues (`DLQ` attribute, `ActiveMQ.DLQ`, prefix `ActiveMQ.DLQ.`) used by
  `ListRows.queue` and `ActiveMqAdmin.isDeadLetter`/`isDeadLetterQueue`. Check: `-Dtest=ListRowsTest` and
  `-Dtest=ActiveMqAdminTest` (retry from `ActiveMQ.DLQ` with `DLQ=false` is sent; from `rd.compat.dlqtest` refused).
- [x] 2.3 Fixture: a two-broker network with a duplex network connector (two containers from `TestBroker`, an
  `activemq.xml` under `openbroker-activemq/src/test/resources/activemq/` with
  `<networkConnector name="a-to-b" uri="static:(tcp://broker-b:61616)" duplex="true"/>`) and
  `<amqt>/ActiveMqNetworkIT`: both serve and connect with no option; two members; a whole listing places each queue on
  its broker; a purge scoped to broker-b reaches broker-b only; the bridge rows of design.md, **asserting and, where they
  differ, fixing the MBean pattern and attribute names**; a retry from `ActiveMQ.DLQ` after a message is
  dead-lettered. CI runs it (`./mvnw verify` is not run locally).
- [x] 2.4 Keep the shared-store pair ITs (`ActiveMqChaosIT`, `ActiveMqLinksIT`, `ActiveMqTckEnvironment` for the pair)
  passing by setting `activemq.store_groups` to the pair's two node ids. Check: `-Dtest=ActiveMqDriverTest` locally;
  the ITs in CI.

## 3. Artemis: by-id outcomes (implementer: artemis and kafka)

- [x] 3.1 `<art>/ArtemisMessages.eachId`: an `ok` reply with value `false` adds its id to `notDone`; reasons per action
  (design.md table) joined with "; "; zero done with every id declined returns the outcome, not an exception.
  `<art>/Errors.refusal`: blank error text names the status. First reproduce against the Artemis TCK broker: retry a
  message that was sent straight to the DLQ (no original address) and record the reply. Check:
  `./mvnw -pl openbroker-artemis -Dtest=ArtemisMessagesTest test` (create the class over the module's existing Jolokia
  fake if it does not exist).

## 4. Kafka: refusals, partial partition reads, mode (implementer: artemis and kafka)

- [ ] 4.1 `KafkaErrors`: the `Call` record, the three metadata keys, `of(Throwable, NodeId, Call)` and the message of
  design.md; drop the "Describe or Alter" text. `Await.get(future, call)`. Check:
  `./mvnw -pl openbroker-kafka -Dtest=KafkaErrorsTest test`.
- [ ] 4.2 Pass a `Call` at every call site of the design.md table (confirm each ACL against Kafka's authorization
  documentation and correct the table in design.md if one differs). Check: `-Dtest=KafkaErrorsTest` (a case per row) and
  the module compiles.
- [ ] 4.3 `Partitions` and `ReplicaLogs`: an authorization refusal of `describeLogDirs` (every broker refused) sets
  `kafka.log_dirs_unavailable` and the new `kafka.log_dirs_permission`; `ReplicaMoves.reassignments` refused leaves
  `kafka.reassignment` out and sets `kafka.reassignment_unavailable` and `kafka.reassignment_permission` (constants in
  `KafkaKinds`). Check: `-Dtest=ReplicaLogsTest` and `-Dtest=ReplicaMovesTest`.
- [ ] 4.4 `ClusterFeatures.assessments`: in ZooKeeper mode the six capabilities are `MODE` with the reasons of
  design.md and no remedy. Check: `-Dtest=ClusterFeaturesTest` (ZooKeeper: six `MODE`; KRaft unchanged).

## 5. Docs and release

- [x] 5.1 Write `docs/adr/0052-an-activemq-classic-connection-is-a-network-of-store-groups.md` (design.md, "ADR"), and
  add it to the ADR index if `docs/adr/README.md` lists ADRs.
- [ ] 5.2 README, ActiveMQ Classic section: the `activemq.store_groups` option with a pair and a network example, the
  migration, the `activemq.network_bridge` kind, the dead-letter names; Kafka section: the refusal metadata and the
  unanswered partition attributes.
- [ ] 5.3 Commits: `feat(activemq)!: connect a network of brokers through store groups` with the `BREAKING CHANGE:`
  migration paragraph; `fix(activemq): recognise ActiveMQ.DLQ by its name`; `fix(artemis): report every message a
  by-id action did not act on`; `fix(kafka): name the refused call and its ACL`; `fix(kafka): list partitions when log
  dirs or reassignments are refused`; `fix(kafka): report KRaft-only capabilities by mode on ZooKeeper clusters`.
- [ ] 5.4 Review by a `reviewer`, CI green (TCK on the oldest and newest broker, japicmp), merge, then
  `gh workflow run release.yml -f version=0.23.0`, `gh run watch`, and check
  `io.github.sudoitir:openbroker-activemq:0.23.0` resolves on Central.
