# broker-sdk-rabbitmq Specification

## Purpose
Defines the RabbitMQ driver: how virtual hosts, exchanges, the three queue types, bindings, shovels, federation links, policies and permissions map onto the SDK's resource model, why browse is offered only on streams, how sends report a message routed nowhere, and how the driver proves it against the TCK.

## Requirements

### Requirement: RabbitMQ is modelled honestly
The RabbitMQ driver SHALL map virtual hosts to namespaces, exchanges to destinations, classic, quorum and stream
queues to subscriptions (one kind per queue type), and bindings, exchange-to-exchange bindings, shovels and
federation links to routes. It SHALL map policies to policies and permissions to access rules. Quorum queue
members SHALL appear as leader and follower placements, each marked in sync or not.

#### Scenario: A quorum queue's members
- **WHEN** a quorum queue runs on three nodes
- **THEN** its placements name the leader and the two followers

#### Scenario: A stream cannot be purged
- **WHEN** the kinds of a RabbitMQ cluster are listed
- **THEN** the stream kind offers no purge verb, and the classic and quorum kinds do

### Requirement: Browse never consumes
The driver SHALL offer browse only where it is non-destructive (stream queues). It SHALL declare browse
unavailable for classic and quorum queues rather than get and requeue messages, and SHALL make no broker call
when refusing it.

#### Scenario: Browsing a classic queue
- **WHEN** a caller asks to browse a classic queue
- **THEN** the driver refuses with `NOT_SUPPORTED` and a reason, and no message is fetched

### Requirement: A peek states what it does to the messages
The driver SHALL show at most 20 messages from the front of a classic or quorum queue and give them back, and the result
SHALL name what that did to them. Before it takes a message, it SHALL refuse with `EFFECT_NOT_ACCEPTED` a peek that counts
towards a delivery limit or delays the messages, unless the request accepts that effect, and SHALL refuse in any case a
peek at a queue that drops a message the first time it is given back.

#### Scenario: A peek that counts as a delivery
- **WHEN** a quorum queue with a delivery limit is peeked at on 4.2 and the request accepts nothing
- **THEN** the peek is refused with `EFFECT_NOT_ACCEPTED` naming `DELIVERY_LIMIT_USED`, and no message is taken

#### Scenario: The next consumer sees the peek
- **WHEN** a quorum queue is peeked at on any release
- **THEN** the result names `DELIVERY_COUNTED`, because the messages' delivery count went up

#### Scenario: A stream named as a queue
- **WHEN** a stream is peeked at under the name of a classic queue
- **THEN** the peek is refused, and the shared connection stays open

#### Scenario: A negative delivery limit on 3.13
- **WHEN** a quorum queue with a delivery limit of -1 is peeked at on 3.13, whatever the request accepts
- **THEN** the peek is refused, and no message is taken

### Requirement: A queue is moved without losing a message
The driver SHALL move the first messages of a classic or quorum queue, up to a maximum, to another queue of the same
virtual host, and SHALL acknowledge a message only after the target confirmed it. It SHALL read what is set
on both queues as it is at that moment, not from a sample. It SHALL refuse, in the preview and when the move starts:
- a source that is deleted with its last consumer, that allows no second delivery, or that has an active single consumer;
- a target that is full, that drops its oldest messages and has no room, that dead-letters what it refuses, that removes
  every message at once, or that is deleted sooner than the call ends;
- a queue of another type than the caller named, and a queue whose settings are not all known to the driver.

It SHALL NOT take more messages than the target has room for. The outcome SHALL separate moved, left and unknown
messages, and SHALL say that messages may be repeated unless the driver knows that they are not. A selection by reference
or filter, a copy and a delete SHALL be refused with `NOT_SUPPORTED` before any broker call.

#### Scenario: The leader of a full target is slow
- **WHEN** the leader of a full quorum target does not answer for two seconds while a move starts
- **THEN** the target is not taken for empty, the move is refused with `DESTINATION_FULL`, and no message is lost

#### Scenario: The target is deleted halfway
- **WHEN** the target of a running move is deleted
- **THEN** the move ends with `TARGET_GONE`, and every message it does not count as moved or unknown is in the source

#### Scenario: A policy was set a moment ago
- **WHEN** a policy limits the target to fewer messages than there are to move, and no statistics show it yet
- **THEN** the move is refused with `DESTINATION_FULL` and no message is taken

#### Scenario: A setting that the driver does not know
- **WHEN** either queue has an `x-` argument or a policy key that is not in the driver's list
- **THEN** the move is refused, names the setting, and takes no message

#### Scenario: A full target is tried again
- **WHEN** a target that refuses messages is full and a move to it is tried several times
- **THEN** each is refused with `DESTINATION_FULL` and no message of the source counts a delivery

#### Scenario: The target would drop its oldest messages
- **WHEN** the target drops its oldest message when full and has less room than there are messages to move
- **THEN** the move is refused with `DESTINATION_FULL` and no message is taken

### Requirement: A queue is empty only when that is proven
The driver SHALL NOT count a quorum queue as 0 when its leader is slow or missing, nor say that a count of 0 is exact while consumers
may hold messages. It SHALL delete a queue or a stream under the condition that it is empty only when that is proven, with the
messages that somebody holds, and SHALL refuse with a reason otherwise. It SHALL refuse to count, purge or delete a queue of
another type than its id says.

#### Scenario: The queue is another kind
- **WHEN** a stream with messages is named as a classic queue and deleted if empty
- **THEN** the delete is refused with `PRECONDITION_FAILED`, and the messages are still there

#### Scenario: The stream cannot be read
- **WHEN** management says twice that a stream holds nothing, and the stream cannot be read over AMQP
- **THEN** the delete under the condition that it is empty is refused with `PRECONDITION_FAILED`

#### Scenario: Somebody holds the messages
- **WHEN** all messages of a classic queue were taken and not acknowledged, and the queue is deleted if empty
- **THEN** the delete is refused, and the messages come back when their holder leaves

#### Scenario: The leader is slow
- **WHEN** a quorum queue with messages is counted while its leader does not answer
- **THEN** the count is unavailable or an estimate above 0

#### Scenario: Messages came a moment ago
- **WHEN** a quorum queue or a stream got messages that management's statistics do not show yet, and is deleted if empty
- **THEN** the delete is refused with `NOT_EMPTY`, and the messages are still there

### Requirement: A send routed nowhere is reported
The driver SHALL publish with publisher confirms and `mandatory`, and SHALL fail a send that the broker returned
unroutable with `NOT_ROUTED`.

#### Scenario: Publishing to an exchange with no binding
- **WHEN** a message is sent to an exchange no queue is bound to
- **THEN** the send fails with `NOT_ROUTED`

### Requirement: The RabbitMQ driver passes the TCK
The driver SHALL pass every TCK case for the capabilities it declares, against a real RabbitMQ cluster, for
classic, quorum and stream queues.

#### Scenario: CI runs the TCK
- **WHEN** the driver's integration tests run on each supported image
- **THEN** every declared capability's TCK cases pass
