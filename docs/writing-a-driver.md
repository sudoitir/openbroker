# Writing a driver

A driver teaches OpenBroker one system. It is a class that implements the driver SPI, a registration file, and a test
class that runs the TCK against a real broker. The Artemis, Kafka, RabbitMQ and ActiveMQ Classic drivers are the worked examples.

## The SPI

Implement `io.github.sudoitir.openbroker.spi.BrokerDriver` (module `openbroker-api`). It must be thread-safe and have a public
no-argument constructor, because `BrokerDrivers.load()` finds it with `ServiceLoader` (ADR-0003). It has four methods:

| Method | What it does |
| --- | --- |
| `system()` | Returns the `BrokerSystem`: the id (`artemis`, `kafka`), the display name, the supported version range in Maven syntax, the schema version, the Java packages of the system's own client, and the filter dialects it evaluates itself. |
| `schema()` | Returns the `ConnectionSchema`: the options a cluster may carry. |
| `verify(ClusterSpec, CredentialSource, DriverContext)` | Reaches the cluster once, returns a `ConnectionReport` (each node's answer and what the account may do) and keeps nothing open. |
| `connect(ClusterSpec, CredentialSource, DriverContext)` | Returns a `ClusterConnection`. |

Register the class in `src/main/resources/META-INF/services/io.github.sudoitir.openbroker.spi.BrokerDriver`, one fully qualified class
name per line (for Artemis, `io.github.sudoitir.openbroker.artemis.ArtemisDriver`). A client library that is not
JPMS-clean makes the driver an automatic module: set `Automatic-Module-Name` in the jar manifest, as the three drivers do.

A `ClusterConnection` gives `nodes()`, `resources()`, `operations()`, `messages()`, `access()`, and optionally
`notifications()` and `transport()`. What only your system has is reached through `unwrap`; native data in attributes is
namespaced by the system id (`artemis.routing_type`).

## Capabilities and the options schema

What an account may do is a `Capability` (package `access`): the standard ones are constants (`MANAGEMENT_READ`,
`SEND`, `BROWSE`, `MOVE_MESSAGES` and others), and a driver adds its own under its system's namespace, as `KafkaAccess`
does with `kafka.quorum`. `ClusterConnection.access()` assesses them live with `check` and `probe`. What a system can do at all
is each kind's set of `Verb`s. Declare a capability only for what you will prove with the TCK, and never emulate what the system lacks.

Declare `BROWSE` only when reading leaves a message as it was. A system that has to take a message to show it declares `PEEK`
and implements `peek`: refuse an effect that the request does not accept before you take a message, and name every effect in
the result.

A bulk action says whether a message may be in the source and in the target afterwards (`mayRepeat` of `BulkOutcome.accounted`):
`false` only when the system guarantees it, with the reason in a comment.

A bulk action on messages has two verbs. `MOVE_MESSAGES` moves the messages a caller chooses. `MOVE_FIRST_MESSAGES` moves the first
ones, up to `Selection.maximum()`; refuse a maximum you cannot keep to. A driver that declares both
also keeps a maximum for the messages a filter chooses. The `BulkOutcome` says `mayRepeat` whenever you do not know
that everything it counts as done has left the source.

Every option your driver reads is declared in `schema()` as an `OptionSpec` (key, type, required, sensitive, default, allowed values,
description, plane). `BrokerDrivers.connect` and `verify` refuse a cluster whose options the schema rejects, with
`INVALID_ARGUMENT` and `NOT_SENT`, before any call is made (ADR-0028). An option you read but did not declare is a defect, and a
sensitive option never appears in a message.

## Kinds and labels

A resource has a `ResourceClass` (the closed, cross-system set) and a `KindId` of the form `<system>.<name>` that your driver
declares (ADR-0002). `resources().kinds()` returns the `Kind`s: id, label, class, verbs, parent, attribute schema and orderings.
Every kind carries a `KindLabel(singular, plural)` in sentence case, which consumers show instead of deriving a name from the id
(ADR-0024). The TCK checks that every kind has one.

## Errors

Every failure is a `BrokerException` carrying a `Status` (the gRPC canonical codes), an `ErrorInfo` with a stable reason in
the AIP-193 style (`CREDENTIALS_REJECTED`, `RESOURCE_GONE`, `HAS_CONSUMERS`) and the native codes in its metadata, and a `Dispatch`:
`NOT_SENT`, `IN_DOUBT` or `REJECTED` (ADR-0004). Classify every failure; a commit without an answer is `IN_DOUBT`. A call on
several nodes returns a `Partial` that names each node's outcome, and the SDK never rolls back a part that was applied.

## Proving the driver with the TCK

The TCK (`openbroker-tck`) is three abstract JUnit classes in package `io.github.sudoitir.openbroker.tck`. A driver extends them in
integration tests (`*IT`) that run against a real broker, usually a Testcontainers one:

| Class | Covers | Hook you implement |
| --- | --- | --- |
| `OpenBrokerTck` | Connecting, nodes, resources, operations and previews, access, errors, browsing and moving messages | `environment()` |
| `MessagingTck` | The transport: senders, receivers and processors, and their guarantees | `environment()` |
| `ChaosTck` | Link loss, cut and killed nodes, failover | `environment()` and `chaos()` |

`environment()` returns a `TckEnvironment`: the driver, a `ConnectRequest` that reaches the test cluster (`request()`), the same
with a wrong password, the kind and the id of a standalone subscription and the attributes that create one
(`subscriptionKind()`, `subscriptionId(name)`, `subscriptionAttributes(name)`), and a filter in the driver's own dialect
(`nativeEquals(name, value)`, `nativeDialect()`). The other methods have defaults, and a case whose default says it is unavailable (for
example `restrictedRequest()`, `mutualTlsRequest()`, `requestToAddress(host, port)`) is skipped. `ChaosTck`'s `chaos()` returns a
`TckChaos` that can `cut`, `heal`, `kill` and `start` a node and names the `serving` node and its `successor` (ADR-0025).

The smallest example is `ArtemisTckIT` in `openbroker-artemis/src/test/java/io/github/sudoitir/openbroker/artemis/`: a Testcontainers
broker, and an anonymous `TckEnvironment` over `new ArtemisDriver()`. `KafkaTckEnvironment`
(`openbroker-kafka/src/test/java/io/github/sudoitir/openbroker/kafka/`) is the larger one: a subscription is a consumer group on a topic,
`KafkaTckIT` extends `OpenBrokerTck` with it over a shared three-broker cluster, and `KafkaMessagingTckIT` and `KafkaChaosIT` reuse it for
`MessagingTck` and `ChaosTck`.

## Running the TCK

The TCK needs Docker, and CI runs `OpenBrokerTck` and `MessagingTck` on at least the oldest and newest release of each system it tests, and `ChaosTck` on the newest; before a release it also runs the versions between, and `ChaosTck` on the oldest Artemis and ActiveMQ Classic. The images are in `.github/ci/matrix.json`. To
run one class against one image, name it with Failsafe's `it.test`:

```bash
./mvnw -pl openbroker-artemis -am verify -Dit.test=ArtemisTckIT -Dartemis.image=apache/artemis:2.57.0
```

`*ChaosIT` classes are excluded from that run; the `chaos` profile runs them (`-Pchaos`).

A new driver lands with a passing TCK for every capability it declares, and CI entries for the releases it supports, oldest and newest where possible.
