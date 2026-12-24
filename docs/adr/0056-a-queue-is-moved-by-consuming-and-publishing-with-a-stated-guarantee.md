# ADR-0056: A queue is moved by consuming and publishing, with a stated guarantee

- **Status**: accepted; adds to [ADR-0033](0033-the-rabbitmq-mapping-browse-only-on-streams.md), whose rule on browsing stays
- **Date**: 2026-12-24
- **Deciders**: Mahdi Amirabdollahi

## Context

Operators empty a dead-letter queue back into the queue its messages came from. Artemis and ActiveMQ Classic have an
operation for it. RabbitMQ has none: its queues give messages only to a consumer, so the driver refused every bulk
action, and people wrote a script that consumes and publishes. Such a script loses messages in ways that show no error:

- A target that is deleted halfway takes nothing, and the broker still confirms every publish. Without `mandatory`,
  1,450 of 2,000 messages were confirmed and lost.
- A target with a length limit drops its oldest message when it is full, which is the default, and confirms the new one.
  250 of 300 messages were lost. A limit in bytes counts more than the bodies on a quorum queue.
- On 3.13 a message published with the `x-death` header of an earlier delivery is taken for a dead-letter cycle, and
  disappears when it expires in the target.
- A quorum queue drops or dead-letters a message that was delivered more often than its delivery limit, and each lost
  connection is a delivery of everything the consumer held.

## Decision

- **Its own verb.** `MOVE_ALL_MESSAGES` moves the first messages of a subscription, up to a maximum
  (`Selection.first`). `MOVE_MESSAGES` keeps its meaning: moving messages that the caller chooses. A kind declares what
  it can do, so a client asks before it calls. A driver that cannot keep to a maximum refuses it.
- **RabbitMQ consumes, publishes and then acknowledges.** Publishes are confirmed and `mandatory`. A message leaves the
  source only after the target's confirm. It is at least once: after an interruption a message may be in both queues.
- **The maximum is kept by the prefetch.** The driver holds an acknowledgement back when it would bring one message too
  many, so nothing beyond the maximum is touched.
- **What would lose messages is refused**, in the preview and again when the move starts: a target that drops its oldest
  message and has no room, and a source whose delivery limit is 0, or negative before 4.0, where that means the same. A source with an active single consumer is refused
  too, because it would give the move nothing. There is no option to go on regardless.
- **Headers that would act again are removed**: `CC`, `BCC` and the delivery counts always, and the `x-death` family
  except on the release series where a test showed that it has no effect (4.2 from 4.2.9, and 4.4).
- **A foreign `user-id` stops the move before that message.** Publishing it would close the channel with messages on
  the way, and removing it would change who the message says it is from.
- **The outcome separates** what was moved, what is left and what is unknown, says why it ended, and says whether a
  message may be in both queues.

### When nothing is repeated

A quorum queue's channel holds acknowledgements back when 32 commands are on the way, and drops them when it closes, so
the last messages of a successful move can come back. The driver sends few acknowledgements, each for many messages, so
that none is held back, and after the last one asks the queue something that it answers in order:

- A classic queue answers a passive declare after the acknowledgements that came before it.
- A quorum queue answers a passive declare from what it has now, which proves nothing. It puts a `basic.get` in its log
  after the acknowledgements. But a `basic.get` takes a message when there is one, so the driver asks only when the
  source is empty. When messages stay in a quorum queue, the outcome says `mayRepeat`, also after a success.

The proof covers a channel and a connection that fail. A broker that crashes later can still undo acknowledgements that it
had not written.

## Consequences

- A move is as fast as consuming and publishing, a few thousand messages per second, and it ends with the call. It is not
  resumed: the caller starts another one for the rest.
- An interrupted move of a quorum queue uses up one delivery of the messages it held.
- Expiry starts again in the target, because RabbitMQ does not say how long a message has waited.
- Message references, filters, copies and deletes stay refused on RabbitMQ.

## Alternatives considered

- **The shovel plugin.** Rejected: it has to be enabled on the cluster, and it does not stop at a target that drops its
  oldest messages.
- **`basic.get` one by one.** It would prove every acknowledgement, at 50 messages per second on a quorum queue.
- **Dead-lettering the queue into the target with a policy.** Rejected: it changes the queue's configuration, and an
  interruption leaves the policy behind.
- **Artemis's `retryMessages(filter)`** as a move back that takes a filter. Left out: on 2.57 it answered that it had
  retried 6 messages, and none had moved.
