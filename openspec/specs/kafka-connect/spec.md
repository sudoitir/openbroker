# kafka-connect Specification

## Purpose
Defines the Kafka Connect facet of the Apache Kafka driver: listing connectors, previewing and applying changes to them, and keeping their secrets from ever leaving the driver. Native Kafka behaviour, reached through `unwrap(ConnectCatalog.class)`; see ADR-0050.

## Requirements

### Requirement: A connection can name one Connect cluster

The driver SHALL accept `connect.url` and `connect.credentials` (`user:password`, sensitive) on a Kafka connection. The URL SHALL be http or https and SHALL NOT carry credentials. Redirects SHALL NOT be followed, and a response past its bound SHALL be refused. The capability `kafka.connect` SHALL be unavailable without a URL, unavailable when the cluster id the worker reports is another Kafka cluster's, naming both, unavailable with the credential as the remedy when the worker refuses it, unavailable with a remedy when the URL or the credential is malformed (a scheme other than http or https, user information in the URL, a credential without a colon), and unknown when the worker cannot be reached or answers with a server error. The credential SHALL NOT appear in an exception message or a log line.

#### Scenario: A worker of this cluster

- **WHEN** the worker's `kafka_cluster_id` is this cluster's
- **THEN** the capability is available

#### Scenario: A worker of another cluster

- **WHEN** the worker reports another cluster id
- **THEN** the capability is unavailable and the reason names both ids

#### Scenario: No URL

- **WHEN** a connection has no `connect.url`
- **THEN** the capability is unavailable, and a call is refused with `INVALID_ARGUMENT`

#### Scenario: A malformed endpoint

- **WHEN** the URL has user information, or the credential has no colon
- **THEN** the capability is unavailable with a remedy, not unknown

#### Scenario: A worker that cannot be reached

- **WHEN** nothing answers at the URL
- **THEN** the capability is unknown, and a call fails with `UNAVAILABLE`

#### Scenario: A credential never appears

- **WHEN** the worker's message repeats the credential's password
- **THEN** the exception message does not contain it, and the request carried Basic authorization

### Requirement: Connectors are listed and read with their tasks, settings and topics

The driver SHALL list connectors, failed ones first and then by name, bounded by a limit and saying how many there are. A connector SHALL carry its name, type, plugin, state, worker, a scrubbed and bounded trace when it failed, its tasks with state, worker and trace, its settings by key, and the topics Connect has seen it use, or the reason there are none to report. The installed plugins SHALL be listed with class, type and version. A connector that does not exist SHALL be `NOT_FOUND`.

#### Scenario: A running connector

- **WHEN** a caller reads a connector that is running
- **THEN** it reads RUNNING with each task RUNNING and its settings

#### Scenario: A failed task comes first

- **WHEN** a connector has a failed task and another connector is running
- **THEN** the failed one is listed first and its task carries a trace

#### Scenario: An unknown connector

- **WHEN** a caller reads a connector that does not exist
- **THEN** the call fails with `NOT_FOUND`

### Requirement: Secrets never leave the driver

The driver SHALL mask a setting on every path a value leaves by, because Connect returns it in clear. A setting SHALL be secret when the plugin types it `PASSWORD` or when its name contains password, passwd, secret, token, credential, jaas, or an API, access, private or secret key; a bare `key` SHALL NOT make it secret. A value that is wholly a config provider reference SHALL be kept as written. A masked value SHALL carry nothing. A change SHALL show a masked setting as added, removed, changed or unchanged and never its value. Traces and messages SHALL be scrubbed of the secret values of the connector and of the endpoint credential. A failed validation call SHALL NOT echo any value of its request, in the exception or in the log, because which of them are secrets is what that call finds out. The plugin a connector names SHALL be found the way Connect finds it: by its full class name, its simple class name, or its simple name without `Connector`, each only when exactly one installed class answers to it (an ambiguous short name matches none). When the plugin list does not settle it, because the name is not there, is ambiguous, or the list cannot be read, validation SHALL be asked with the class as given. Only a definite answer that there is no such plugin, for a class that a readable plugin list does not have (a 404, or a 400 or 500 whose message says Connect found no class of that name) SHALL make the plugin missing, because a current worker answers that with a 500 and an older one with a 400. For a missing plugin (an orphaned connector) the driver SHALL mask by the name rule and, on top of it, by everything that could be a secret (a key, certificate, authentication detail, pin or salt, but not a converter), which suffices to list, read, delete, pause, resume and restart the connector; a create or a settings change of that plugin SHALL be refused with `INVALID_ARGUMENT` saying the cluster has no such plugin. If the worker has the plugin and it cannot be asked its types, the read SHALL fail with `UNAVAILABLE` and no value, rather than return a secret as plain or hash it into an etag.

#### Scenario: A named secret

- **WHEN** a connector has `db.password` set
- **THEN** a read, a list and every preview show it masked, and Connect itself returns it in clear

#### Scenario: A typed secret with an innocent name

- **WHEN** a mirror connector is previewed with `ssl.keystore.key`
- **THEN** it is masked, though no word in its name says so

#### Scenario: A failed validation

- **WHEN** the worker fails a validation and its message repeats a value of the request that the plugin types as a password under an innocent name
- **THEN** the value is in neither the exception message nor the log line

#### Scenario: An orphaned connector

- **WHEN** a connector is listed whose plugin is no longer installed, and the worker answers that plugin's validation with 400
- **THEN** the list, the read, a delete and a pause of it work with its secrets masked by name, no other connector is hidden, and a settings change or a create of that class is `INVALID_ARGUMENT` without any value

#### Scenario: A connector named by an alias

- **WHEN** a connector's class is given as its simple name or without the `Connector` suffix
- **THEN** its plugin's password-typed settings are masked, and a settings change of it is accepted

#### Scenario: An ambiguous alias

- **WHEN** a connector's class is a short name that two installed classes answer to
- **THEN** neither is chosen, validation is asked with the name as given, and nothing fails open

#### Scenario: A plugin list that cannot be trusted

- **WHEN** the plugin list fails or omits an installed plugin
- **THEN** validation with the class as given settles the typing, and a failure of that too fails the read with no value

#### Scenario: A create of a class the worker does not have

- **WHEN** a caller previews a create with a connector class the worker does not have
- **THEN** the call fails with `INVALID_ARGUMENT` naming the class and no value of the request

#### Scenario: The plugin cannot be asked

- **WHEN** the worker answers the plugin's validation with a server error
- **THEN** the read fails with `UNAVAILABLE`, and no setting is returned as plain

#### Scenario: The key converter is not a secret

- **WHEN** a connector sets `key.converter`
- **THEN** it is shown as it is

#### Scenario: A provider reference

- **WHEN** a secret setting is `${file:/etc/secrets/db:password}`
- **THEN** it is shown as written

#### Scenario: A trace

- **WHEN** a task fails and its trace contains the connector's secret
- **THEN** the trace the driver returns shows it scrubbed

### Requirement: A connector change is previewed without writing

The driver SHALL preview a create, a settings change, a delete and a control (pause, resume, restart with its options), and SHALL write nothing. A settings preview SHALL be built from Connect's validation of the merged settings and the connector as it is, SHALL carry each touched setting before and after, what validation refused with its key, whether Connect would accept it, the tasks it reaches, the topics, and what it does, and an etag. A create preview SHALL refuse a name that is taken. An invalid configuration SHALL be a preview that is not valid, not an exception. The etag SHALL cover the name, type, plugin, the settings that are not secret, the names of the secret settings and the state, and a control's etag SHALL add the tasks and their states. Secret values SHALL NOT be in an etag.

#### Scenario: An invalid create

- **WHEN** a caller previews a sink with no topics
- **THEN** the preview is not valid with Connect's errors, and no connector exists

#### Scenario: A taken name

- **WHEN** a caller previews creating a name that exists
- **THEN** the preview is not valid and says the name is taken

#### Scenario: An invalid change

- **WHEN** a caller previews `tasks.max` set to a word
- **THEN** the preview is not valid with an error on `tasks.max`

#### Scenario: A secret in the edit

- **WHEN** a caller previews an edit that sets a secret setting, to a new value or to the value it already has
- **THEN** the change reads changed with both sides masked, because the driver never compares an edited secret with the current one; a secret that is not being changed is simply not in the edit

#### Scenario: The secret's value is not in the etag

- **WHEN** only a secret's value differs between two connectors
- **THEN** their etags are equal

### Requirement: A connector change is applied on its etag

The driver SHALL apply a change only while the connector's etag matches the preview, and a stale one SHALL be refused with `FAILED_PRECONDITION` and `PRECONDITION_FAILED` and write nothing. A create SHALL use POST and SHALL NOT replace a connector: a name that exists SHALL be `ALREADY_EXISTS`. An update SHALL merge the edit into the current settings and send them whole, so a secret that is not in the edit is kept. A delete, a pause, a resume and a restart SHALL return or leave the connector as it then reads. After an accepted write the connector SHALL be read back, a miss tried again briefly, and a failure of the read-back SHALL be reported as in doubt, never as not sent. Connect's statuses SHALL map to the SDK's: 404 `NOT_FOUND`; 409 on a create `ALREADY_EXISTS` when the name is there on a re-read, and `UNAVAILABLE` marked `connect.rebalancing` when it is not; another 409 `UNAVAILABLE` marked `connect.rebalancing` and not applied; 400 and 422 `INVALID_ARGUMENT` with a redacted message; 401 `UNAUTHENTICATED`; 403 `PERMISSION_DENIED`; a server error `UNAVAILABLE`, and `IN_DOUBT` on a write, as is a timeout.

#### Scenario: Create on the preview

- **WHEN** a caller applies a valid create with its etag
- **THEN** the connector exists and runs, and creating the same name again is `ALREADY_EXISTS`

#### Scenario: An update keeps the secret

- **WHEN** a caller changes `topics` of a connector that has a secret
- **THEN** Connect still holds the secret, and the caller never sent it

#### Scenario: A stale update

- **WHEN** the connector's settings change between the preview and the apply
- **THEN** the apply is refused and the settings are the later ones

#### Scenario: Pause, resume and restart

- **WHEN** a caller pauses, resumes and restarts a connector on each preview's etag
- **THEN** it reads PAUSED, then RUNNING, then RUNNING again after the restart

#### Scenario: Delete

- **WHEN** a caller deletes a connector on its preview
- **THEN** it is gone and the preview said that Connect keeps the offsets it stored

#### Scenario: A rebalance

- **WHEN** Connect answers a change with 409 because of a rebalance
- **THEN** the call fails with `UNAVAILABLE` marked `connect.rebalancing`, not sent as applied

#### Scenario: A write that fails on the server

- **WHEN** Connect answers a write with 500
- **THEN** the call fails with `UNAVAILABLE` and the dispatch is in doubt
