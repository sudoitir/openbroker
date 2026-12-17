# ADR-0050: Client quotas and Kafka Connect are Kafka facets

- **Status**: accepted
- **Date**: 2026-12-17
- **Deciders**: Mahdi Amirabdollahi

## Context

A Kafka cluster is throttled by client quotas (a limit per user, client id, both, or IP address) and is often run beside a Kafka Connect cluster whose connectors move data in and out of it. Neither has a counterpart in the other systems this SDK speaks. RabbitMQ limits counts per user and virtual host, Artemis has resource limits per user, NATS has limits per account, Solace has client profiles, Pulsar sets rates per namespace or topic, and the rest have no equivalent through their own API. Connect is a separate HTTP service, not part of the brokers.

Both need the preview vocabulary that already exists (`Preview`, `Precondition.ifMatch`, `EtagBasis`), and both carry a risk the neutral facets do not: Connect returns a connector's secrets in clear, and a quota's reach cannot always be listed.

## Decision

- **Both are facets of `openbroker-kafka`**, reached with `ClusterConnection.unwrap(ClientQuotas.class)` and `unwrap(ConnectCatalog.class)`, as the schema catalog is (ADR-0038). They add no `ResourceClass` and no `Operation`. Their capabilities are `kafka.client-quotas` and `kafka.connect`. A new capability, `kafka.authorizer`, says whether the brokers run an ACL authorizer, so a caller does not discover it from a refused ACL call.
- **Every write is previewed and applied on an etag** (`EtagBasis.CONFIGURATION`, enforcement `CHECKED_BEFORE`). A stale etag is `FAILED_PRECONDITION` / `PRECONDITION_FAILED` and writes nothing.
- **Quotas.** The preview asks the cluster to validate the change (`alterClientQuotas` with `validateOnly`) and names every listed entity whose effective limit changes. Precedence is computed from the rows in Kafka's documented order (user and client id, user and default client id, user, default user and client id, default user and default client id, default user, client id, default client id; the first row that sets a key wins). A change lowers when it holds the entity to a tighter effective limit, which is read from those rows before and after, not from the entity's own row, in a pure class with its own unit test. The etag covers every quota row, because an effective limit depends on all of them. A default's reach cannot be listed, so its preview gives no count and says why, not an estimate. The capability is assessed from the API keys the brokers serve (DescribeClientQuotas and AlterClientQuotas) and then a describe, since the keys alone do not prove the account may describe.
- **Authorizer.** The probe describes the ACLs that match nothing. An answer, or a refusal for lack of permission, means an authorizer runs. A `SecurityDisabled` refusal makes the capability unavailable, with the setting that turns one on. The answer is kept per connection until a reconfigure; a probe that could not tell is unknown and is asked again.
- **Connect speaks REST** at `connect.url`, with `connect.credentials` as `user:password` (sensitive, never echoed). The HTTP client of the schema registry moves to `kafka.internal.http` and both share it: hostname verification on, no redirects, bodies capped. The `kafka.internal*` packages join the japicmp excludes, since they are not API.
- **The capability reads the endpoint.** No URL is unavailable. `GET /` answering with this cluster's `kafka_cluster_id` is available; another cluster's id is unavailable, naming both; a refused credential is unavailable with the credential as the remedy; a failure to reach it, or a server error, is unknown, so the entry stays and a caller says it is unreachable.
- **A preview of a connector change is built from Connect's validation endpoint and the connector as it is**, because Connect has no dry run for a write. A create uses `POST`, never `PUT`, which would overwrite. An update is an edit (set, remove) merged into the raw current settings and sent whole, so a secret that is not being changed is never retyped by the caller.
- **Secrets are masked inside the driver on every read path.** A setting is secret when the plugin types it `PASSWORD` (from the validation endpoint, once per plugin class per call) or when its name matches `password`, `passwd`, `secret`, `token`, `credential`, `jaas`, or an API, access, private or secret key. A bare `key` is not a secret, or `key.converter` would be masked. A value that is wholly a config provider reference (`${provider:path:key}`) is kept as written, because it is not the secret. A masked value carries nothing: a change shows whether a secret is set, changed or unchanged, never its value. Traces and messages are scrubbed of the connector's secrets and of the endpoint's credential.
- **The connector etag** covers the name, type, plugin, the non-secret settings, the names of the secret settings and the state; a control's etag adds the tasks and their states. Secret values are left out, so a weak password has no guessable digest and a secret changed elsewhere does not invalidate a preview.
- **Errors.** Connect's 404 is `NOT_FOUND`; a 409 on create is `ALREADY_EXISTS`; any other 409 (a rebalance) is `UNAVAILABLE`, marked `connect.rebalancing` and not applied; 400 and 422 are `INVALID_ARGUMENT` with a redacted message; 401 is `UNAUTHENTICATED`; 403 is `PERMISSION_DENIED`; a server error is `UNAVAILABLE`, and on a write it is `IN_DOUBT`, as is a timeout.
- **These are proved by driver tests against real services**: a three-broker cluster for quotas and the authorizer, and a Connect worker (the Apache Kafka image run with `connect-distributed.sh`) for the catalog. A stub server stands in only for what a worker will not say on demand: another cluster's id, a refusal, a rebalance and a server error. They are not TCK facets, for the reason ADR-0038 gives.

## Consequences

- A tool author or an application developer gets previewed quota and connector changes without writing a Connect client or a precedence table.
- Another system that grows a comparable facet does not have to fit this one: the vocabulary is Kafka's own (limit keys such as `producer_byte_rate`).
- The quota API floor is Kafka 2.6, and IP quotas need a broker that takes them; older brokers read unavailable. This differs from the driver's supported floor (ADR-0032) and is not resolved here.
- The connector etag does not change when only a secret changes, so a preview taken before such a change still applies. That is the price of not putting a digest of a secret into an etag.
- A quota is read from the one broker the Admin client asks, and a broker serves metadata from its own copy, which trails a change by a moment. An etag taken from a broker that has not yet seen another operator's change does not tell that change apart; that is the window of `CHECKED_BEFORE`. A read straight after a write may need a second look.
- A Connect worker answers `GET /` before it has joined its group, and a request that needs the herder waits for it, so a call right after the worker starts may take its whole timeout.
- A listing of connectors asks the plugin of each distinct class for its types, so it costs one validation request per class.
- A name that re-resolves between a caller's check of `connect.url` and the driver's dial is not defended against here; the caller that checks the endpoint carries that risk.
- A secret that shows up in a setting no rule can tell (a path that contains it, say) is not masked in that setting. Only the traces and messages are scrubbed of the secret values the driver knows.

## Alternatives considered

- **A neutral quota kind on every driver.** Rejected. The other systems' limits are not per user and client id; each would pretend, or return an empty list as if it were an answer.
- **A Connect client in each consumer.** Rejected. Tool authors and application developers would each write the validation, masking and merge, and one of them would get the masking wrong.
- **Masking by name only.** Rejected. A plugin may type a setting as a password under a name that says nothing (the mirror connector's `ssl.keystore.key`); the type comes from the plugin.
- **Putting secret digests in the etag.** Rejected. A digest of a weak password is guessable.
