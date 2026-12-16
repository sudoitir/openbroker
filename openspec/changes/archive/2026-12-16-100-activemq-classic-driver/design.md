# Design: `openbroker-activemq` (change 100)

The ActiveMQ Classic driver. Library facts were read from Context7 (`/apache/activemq-website` and
`/apache/activemq`), Docker Hub, Maven Central, and the `conf/` directories of the `apache/activemq:5.18.7`
and `apache/activemq:6.4.0` images. **(U)** marks a fact not confirmed yet; each is listed under Risks.

## Facts the design rests on

- The current image is `apache/activemq` (5.18.7 to 6.4.0). `apache/activemq-classic` stopped at 6.2.0.
- In the 6.4.0 image, Jetty listens on `127.0.0.1` (`conf/jetty-spring.properties`, `jetty.http.host`), an
  `InetAccessHandler` admits only loopback (`conf/jetty/jetty-security.xml`), and `/api/jolokia/*` is limited
  to the `admins` group (`conf/groups.properties`). `conf/jolokia-access.xml` requires an `Origin` from an
  `allow-origin` list (strict checking) and refuses every write and exec except a few reads, including
  `purge`, `moveMessageTo`, `addQueue` and the other operations the driver needs.
- In the 5.18.7 image, Jetty binds to `jetty.host` (the image sets `0.0.0.0`), `/api/*` admits any user of
  `conf/jetty-realm.properties`, and `jolokia-access.xml` requires an `Origin` or `Referer` but allows every
  operation on `org.apache.activemq:*`.
- So a locked Jolokia is the normal case, not the exception. The client always sends an `Origin` header (the
  endpoint's own origin), and a refusal is reported with the remedy for the file that caused it.
- A shared-store standby opens no transport connector until it holds the lock. A pair cannot be discovered, so the
  caller declares its nodes.
- `org.apache.activemq:activemq-client` 6.4.0 (`jakarta.jms`) serves 5.18 and 6.x brokers: OpenWire negotiates
  down to the lower version. Its runtime dependencies are `slf4j-api`, `jakarta.jms-api` and `hawtbuf`.

## Decisions

| # | Decision | Rejected |
|---|---|---|
| 1 | Module `openbroker-activemq`, package `io.github.sudoitir.openbroker.activemq`, system id `activemq`, name "Apache ActiveMQ Classic", range `[5.18.0,)`, kinds and native keys `activemq.*`, filter dialect `activemq.selector`, message extension `jms.*` (the existing `JmsExtension`). | `activemq-classic`: a clumsy kind prefix, and the vendor dropped the `-classic` image. |
| 2 | A Jolokia client of the driver's own in `internal.jolokia`, adapted from the Artemis driver: an `Origin` header, Classic's broker-name pattern, Classic's refusal hints. | A shared Jolokia module: one more published artifact for two users, and Jackson for every Kafka user if it went into `openbroker-support`. A third user is the trigger to extract one (ADR-0046). |
| 3 | The declared nodes are one shared-store group. Data: dial the last-served node, then the others in order; the first OpenWire handshake that succeeds is the serving node (`LinkEvent.servedBy`). Management: the first node whose Jolokia answers `Slave=false`. Each node's outcome is in the `Partial`. Two serving at once fail `FAILED_PRECONDITION`. | The client's `failover:` transport: it hides the loss, replays the old credentials, bypasses the interceptor's `link.recover` and cannot name `servedBy` (ADR-0011 keeps recovery in the driver). |
| 4 | Browse runs over an OpenWire `QueueBrowser` from the head until the broker ends it (`maxBrowsePageSize`). When the window ends before the queue does, the page says so in `BrowsePage.bound()` with the remedy. `ALL` totals are exact (`QueueSize`); `MATCHING` is exact only when the window covered the queue, and otherwise `Count.Unavailable` with the reason. Without management both totals are `Count.Unavailable`, and a page the broker ended carries a bound saying the window could not be checked. | Jolokia `browse()`: browse would depend on management. Inferring the bound from the totals: a guess. The gap is the SDK's, so the SDK gains `BrowseBound` (ADR-0047). |
| 5 | Notifications poll the queue, topic and consumer listings (`activemq.watch_interval`, default `PT10S`). Advisory topics were not built (the slice slipped); polling is the only stream. | Advisories only: under the authorization plugin they are readable by admins only, and events are missed while disconnected. |
| 6 | Deduplication `NONE`. | `SESSION`: the broker suppresses duplicates by producer id only across its own failover transport. |
| 7 | `SystemRetry.NONE`, so the `DEFAULT` retry resolves to managed, in the client (`maximumRedeliveries=-1`). | Treating the client's `RedeliveryPolicy` as the system's: it is client code. |
| 8 | A send to a topic with no subscriber succeeds; no `NOT_ROUTED` (ADR-0035). | Watching the `NoConsumer` advisory: off by default, asynchronous, not tied to a send. |
| 9 | Release 0.18.0, a minor. The build baseline moves to `0.18.0-SNAPSHOT` and the API check compares against `0.17.0`. | A patch release. |

## Kinds

| Kind | Class | Verbs |
|---|---|---|
| `activemq.queue` | SUBSCRIPTION, standalone | LIST GET CREATE DELETE PURGE BROWSE COUNT SEND RECEIVE MOVE_MESSAGES COPY_MESSAGES DELETE_MESSAGES RETRY_MESSAGES |
| `activemq.topic` | DESTINATION | LIST GET CREATE DELETE SEND |
| `activemq.durable-subscription` | SUBSCRIPTION under a topic | LIST GET CREATE DELETE COUNT (estimate) |
| `activemq.connection` | CONNECTION | LIST GET CLOSE |
| `activemq.consumer`, `activemq.producer` | CONSUMER, PRODUCER | LIST GET |

Etags do not name an incarnation (ADR-0034). The etag of a delete of a queue holds its size, so a grown backlog refuses it; a purge's does not (the TCK asks that a grown backlog does not refuse a purge). Retry on a queue whose `DLQ` attribute is false fails
`FAILED_PRECONDITION`.

## Messaging

- Sessions use individual acknowledgement; a lane is one consumer with prefetch 1.
- Accept acknowledges the one message. Release without a delay reopens the consumer. Release with a delay holds the
  message and delivers it again from the same receiver, so the broker scheduler is not needed.
- Reject with a target copies the message and then acknowledges it; without a target the broker's dead-letter path
  applies (U: reachable API; the fallback drops, as the Artemis driver does).
- Guarantees AT_MOST_ONCE, AT_LEAST_ONCE, TRANSACTED. Orderings NONE, GROUP (`JMSXGroupID`), SUBSCRIPTION.
  Prefetch is bounded in messages.
- Headers map to the neutral fields: id, correlation, reply-to, type, priority, `expiresAt`, `durable`,
  `producedAt`, `deliveryCount` (redeliveries + 1), `groupId`, `origin`.
- Object messages are opaque bytes: `getObject()` is never called, the trusted packages are empty, and an object
  send is refused.
- Refused as `UNIMPLEMENTED`: `deliverAt` sends, `MessageAction.DeadLetter`, `Update`, `Seek`,
  `Truncate`, `Pause`/`Resume`, receive or browse on topics and durable subscriptions, `AtSnapshot`, XPath
  selectors, and `countBy` beyond the browse window.

## Security

- OpenWire endpoints accept only `tcp://host:port` and `ssl://host:port` with no query, so `failover:`,
  `vm:`, `discovery:` and option injection are refused.
- Names containing `,`, `?` or `://` are refused. Selectors are parsed before use.
- TLS hostname verification is on and turned off only by `TlsMaterial.hostnameVerification()=false`; there is no
  trust-all path. The `SSLContext` reaches the client through the connection factory that dials, so no JVM-wide setting is touched and two clusters never share material.
- Jolokia: no redirects, bounded bodies, and `JolokiaRequest.toString` withholds arguments.

## Access

- `MANAGEMENT_READ` is `UNAVAILABLE` with a remedy when no management endpoint is declared or it cannot be
  reached (`JETTY_REMOTE_ACCESS`), on 401 (`WEB_CREDENTIALS`), and on 403 (`JOLOKIA_ADMIN_ROLE`,
  `JOLOKIA_ORIGIN` or `JOLOKIA_OPERATIONS`).
- `BROWSE`, `SEND` and `RECEIVE` are judged from the data endpoint alone. `connect()` succeeds with only data
  endpoints.

## Connection shape

- Every node is declared with a `DATA`/`openwire` endpoint (`tcp://` or `ssl://`) and optionally a
  `MANAGEMENT`/`jolokia` endpoint (`http(s)://host:8161/api/jolokia`). Cluster-wide endpoints are refused:
  the group is the declared nodes.
- Options: `activemq.watch_interval` (ISO-8601 duration, at least one second, default `PT10S`).

## Seam

The driver is built in parallel lanes that never edit the same file. The foundation creates the module, the shared
types below and stubs with their final constructor shapes. Each lane then fills in bodies inside the files it owns.
A defect in another lane's file is reported to that file's owner and never patched in place.

Base package: `io.github.sudoitir.openbroker.activemq` (written `activemq` below).

### Ownership

| Owner | Files |
|---|---|
| Foundation and integration | `activemq.ActiveMqDriver`, `ActiveMqKinds`, `ActiveMqOptions`, `ActiveMqRemedies`, `ActiveMqFilters`, `package-info`; the root `activemq.internal` package (`NodeHandle`, `ClusterContext`, `ServingNode`, `QueueAdmin`, `MessagingPlane`, `Names`, `Refusals`, `Unimplemented`, `package-info`); test fixtures `TestBroker`, `TestPki`, `ActiveMqFixtureIT` and `src/test/resources/activemq/**`; the tests `ActiveMqDriverTest`, `NamesTest`, `ServingNodeTest`; the integration tests `ActiveMqTckIT`, `ActiveMqManagementLockedIT`, `ActiveMqTlsIT`, `ActiveMqSurfaceTest`; poms, CI and docs |
| Jolokia lane (management) | public `activemq.JolokiaRequest`, `JolokiaResponse`, `ActiveMqManagement`, `ActiveMqJolokia`; `activemq/internal/jolokia/**` and `activemq/internal/admin/**` with their tests (`JolokiaClientTest`, `FixtureServer`, `ActiveMqAccessTest`, `ClusterTest`, `ListRowsTest`, `ActiveMqOperationsTest`, ...) |
| OpenWire lane (messaging) | `activemq/internal/openwire/**` and `activemq/internal/messaging/**` with their tests (`BodiesTest`, `EndpointsTest`, `OpenWireTlsTest`, `BrowseWindowTest`, `ActiveMqTransportCapabilitiesTest`, `ActiveMqMessagingTckIT`, `ActiveMqBrowseIT`); the chaos fixture `ChaosBroker` and `ActiveMqChaosIT` in the test root package |
| API lane | `openbroker-api` `BrowsePage`, `BrowseBound`, `BrowsePageTest` (done by the foundation in this change) |

A constant a lane needs in a foundation file (a native key in `ActiveMqKinds`, a remedy in `ActiveMqRemedies`)
goes into a constant of the lane's own package first. Integration moves it to the public class.

### Shared types (root `activemq.internal`, foundation-owned)

- `record NodeHandle(NodeId id, Optional<URI> jolokia, String openwire)`: one declared node as the caller gave it.
  `NodeHandle.of(NodeSpec)` reads the first `MANAGEMENT`/`jolokia` endpoint (optional) and the first
  `DATA`/`openwire` endpoint (required, already checked by `ActiveMqDriver.requireShape`). Constants
  `JOLOKIA` and `OPENWIRE` are the protocol names. The OpenWire address is parsed and validated by the OpenWire
  lane (`internal.openwire.Endpoints`).
- `final class ClusterContext`: what every facet of one connection shares. It is built from
  `(ClusterSpec spec, CredentialSource credentials, DriverContext context)` and offers `spec()`,
  `credentials()`, `context()`, `options()` (the `ConnectOptions`), `nodes()` (declared order),
  `nodes(Scope)`, `node(NodeId)` (`NOT_FOUND` when unknown), `serving()`, `watchInterval()` and
  `reconfigure(ClusterSpec)`. It is thread-safe.
- `final class ServingNode`: the node that served last, shared by both planes. `last()`, `served(NodeId)`,
  `dialOrder(List<NodeHandle>)` (the last-served node first, then the rest in declared order) and
  `twoServing(NodeId, NodeId)`, the `FAILED_PRECONDITION` failure for two nodes serving at once.
- `interface QueueAdmin`: what messaging asks of management, with no Jolokia type in its signatures. The admin
  lane implements it; the messaging lane only calls it.
  - `long queueSize(ResourceId queue)`: the exact `QueueSize` on the serving node.
  - `boolean isDeadLetterQueue(ResourceId queue)`: the `DLQ` attribute.
  - `BulkOutcome actOnIds(ResourceId queue, List<MessageRef> refs, MessageAction action)`: one exec per message,
    50 per POST; each message not acted on is in `notDone`.
  - `BulkOutcome actOnMatching(ResourceId queue, Optional<String> selector, MessageAction action)`: the
    `*Matching*` operations (a purge and a delete without a selector use `removeMatchingMessages("")`, which
    counts exactly) or `retryMessages`. The selector is already parsed and bounded by the messaging lane, so admin
    does not bound it again.
  - `Assessment management()`: whether management can answer, with the remedy when not.
  - Every method fails with a `BrokerException` (`UNAVAILABLE` or `FAILED_PRECONDITION` with the remedy in
    the message) when management cannot answer. Messaging turns that into `Count.Unavailable` where a count is
    asked for.
- `interface MessagingPlane extends AutoCloseable`: what the connection asks of messaging. `messages()`,
  `transport()`, `Optional<Assessment> assess(Capability, Optional<ResourceId>)` (an answer for `BROWSE`,
  `SEND` and `RECEIVE`, judged from the data endpoint alone, and empty for other capabilities), and `close()`
  without a checked exception.
- `Names.requireSimple(String what, String name)`: refuses a destination name containing `,`, `?` or `://`
  (composite destinations and destination options) with `INVALID_ARGUMENT`. Both lanes call it before a name
  reaches the broker.
- `Refusals.invalid(String message)`: `INVALID_ARGUMENT`, not sent. `Unimplemented.of(String what)`:
  `UNIMPLEMENTED`/`NOT_SUPPORTED`, not sent, for what Classic cannot do. `Unimplemented.notYet(String what)`
  is for the stubs only and is gone when integration ends.

### Test fixture

`TestBroker` (test root package) starts the image the build names (`-Dactivemq.image`, default
`apache/activemq:6.4.0`) with the files in `src/test/resources/activemq`: `admin`/`admin` may do everything and
is a console administrator; `restricted`/`restricted` may use only `tck.*` and `tck.*.*` (the entries a destination matches are combined, so `tck.denied.x.*` is outside them) and, on 6.x, is refused by Jolokia
(403). Jolokia admits any `Origin` but requires one, and allows every operation on `org.apache.activemq:*`.
OpenWire listens on 61616 and over TLS on 61617 with the certificate `TestPki` makes (`localhost`,
`127.0.0.1`, `activemq-1`, `activemq-2`). Helpers: `container(pki)`, `request`, `dataOnly`, `tls`,
`material`, `node`, `jolokiaUrl`. `ActiveMqFixtureIT` proves the fixture on both images.

### Constructor shapes

```java
// activemq.ActiveMqDriver (foundation)
ClusterContext cluster = new ClusterContext(spec, credentials, context);
return new ActiveMqConnection(DESCRIPTION, cluster, admin -> new ActiveMqMessaging(cluster, admin));

// activemq.internal.admin.ActiveMqConnection (Jolokia lane): implements ClusterConnection
public ActiveMqConnection(BrokerSystem system, ClusterContext cluster,
        Function<QueueAdmin, MessagingPlane> messaging)
public ConnectionReport verify()

// activemq.internal.messaging.ActiveMqMessaging (OpenWire lane): implements MessagingPlane
public ActiveMqMessaging(ClusterContext cluster, QueueAdmin admin)

// activemq.internal.messaging.ActiveMqTransport (OpenWire lane): implements Transport, AutoCloseable
public ActiveMqTransport(ClusterContext cluster)

// activemq.internal.messaging.ActiveMqMessages (OpenWire lane): implements Messages
public ActiveMqMessages(ClusterContext cluster, QueueAdmin admin)
```

`ActiveMqConnection` builds its `QueueAdmin`, passes it to the function, and returns the plane's
`messages()` and `transport()`. Its `close()` closes the plane. Until each lane fills its stubs, they throw
`Unimplemented.notYet`.

## Risks

- **(U)** The default `maxBrowsePageSize`: the queue MBean exposes `MaxBrowsePageSize` (400) and `MaxPageSize` (200) on 6.4.0, yet a browse of 450 messages returned all 450 there, so the window the driver reports is the one it measures.
- **(U)** Whether a standby also keeps Jetty closed. The design tolerates either.
- **(U)** Client details: redelivery state on consumer close, a public poison acknowledgement,
  `ConnectionViewMBean.stop`. Fallbacks: synchronous sends, and a reject without a target drops.
- **(U)** Whether a japicmp package exclude covers sub-packages. Moot until the first release of the module, which
  skips the check.
- The 6.x image runs as a non-root user, so a shared store volume needs the chmod step the Artemis chaos fixture does.
- Size: if the work overruns, advisories slip first. The data plane and the chaos legs never slip.

## As built

- Advisory notifications (unit M) were not built. The assessment names polling; the README and ADR-0046 say so.
- Notifications poll queues, topics and consumers. A second watch diffs the consumer listing and emits
  `CONSUMER_ATTACHED` and `CONSUMER_DETACHED` with the subscription, which the generic polling does not.
- Reads and operations run on the management node only (the first node, last-served first, answering
  `Slave=false`); other scoped nodes are `SKIPPED`. Listings are read whole, then filtered and paged in the driver
  (the continue token is an offset). A browse `AtOffsets` takes the offset of the node that answers.
- Create accepts `durable=true` on queues and topics and only a `filter` on durable subscriptions; other attributes
  are `INVALID_ARGUMENT` before anything is sent. Retry by selector and dead-lettering by hand are `UNIMPLEMENTED`.
- A name becomes an object name only when it matches `[A-Za-z0-9._-]+`; any other is found by listing and comparing
  the `Name` attribute. `Names.requireSimple` refuses `*` and `>` segments for every caller.
- A refused `Origin` is HTTP 200 with a body status of 403, which the client maps to the origin remedy; HTTP 403 is
  the admin-role remedy, 401 the web-credentials remedy, a refused connection the console remedy.
- A reject with no dead-letter target sends a hand-built poison acknowledgement, which reaches `ActiveMQ.DLQ` on 6.4.0.
  A pulling receiver waits briefly for each message after the first, because a no-wait receive can answer empty while
  a large message is still arriving.
- Verified on 5.18.7: `ActiveMqTckIT` (30 run, 3 skipped), `ActiveMqMessagingTckIT`, `ActiveMqTlsIT`,
  `ActiveMqManagementLockedIT`, `ActiveMqFixtureIT`. Run on 6.4.0 only: `ActiveMqLinksIT`, `ActiveMqBrowseIT`. Never run:
  `ActiveMqChaosIT` (the chaos CI leg runs it).
