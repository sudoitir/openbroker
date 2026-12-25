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

- **Its own verb.** `MOVE_FIRST_MESSAGES` moves the first messages of a subscription, up to a maximum
  (`Selection.first`). `MOVE_MESSAGES` keeps its meaning: moving messages that the caller chooses. A kind declares what
  it can do, so a client asks before it calls. A driver that cannot keep to a maximum refuses it.
- **RabbitMQ consumes, publishes and then acknowledges.** Publishes are confirmed and `mandatory`. A message leaves the
  source only after the target's confirm. It is at least once: after an interruption a message may be in both queues.
- **The maximum is kept by the prefetch.** The driver holds an acknowledgement back when it would bring one message too
  many, so nothing beyond the maximum is touched.
- **What would lose messages is refused**, in the preview and again when the move starts. The table below says what that is.
  A source with an active single consumer is refused too, because it would give the move nothing. There is no option to go on
  regardless.
- **Settings are read as they are set, not as they were sampled.** The policy that the management API shows with a queue's
  statistics is up to ten seconds old. From 4.2 (seen on 4.2.9) the driver asks for the queue without statistics, which
  names the policy in effect. Before that it reads the queue's policy by its name, and picks the operator policy as the
  broker does. When it cannot tell, the move is refused: the account may not read policies, two operator policies have the
  same priority, or a pattern uses syntax that Java and the broker may read differently.
- **A zero is believed only from a queue that is proven to be running.** See below.
- **What is not known is not safe.** A setting that is not in the table is refused by its name, and any overflow mode but
  `reject-publish` counts as dropping the oldest message.
- **No message is taken only to be given back.** The move is capped at the room in the target, also when the target would
  refuse the rest itself, and a full target is refused: on a quorum source each return uses up the delivery limit.
- **The window follows the bytes that arrive.** The first window is 20 messages, and the largest body so far sets the next.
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
  source is empty. When messages stay in a quorum queue, or the move is stopped, the outcome says `mayRepeat`, also after a success.

The proof covers a channel and a connection that fail. A broker that crashes later can still undo acknowledgements that it
had not written.

### A zero is not good news until it is proven

For a move, "no messages" is what allows it: room in the target, or a source that is done. RabbitMQ also says it when it does not
know. Seen on 3.13.7 and 4.4.0:

- A passive declare of a quorum queue without a leader answers "no messages, no consumers" within a few milliseconds.
- When the leader takes more than 250 ms, the answer is the same.
- A sample from before the messages came says 0, and a queue that was never sampled has no number, or 0.
- Up to 3.13 the queue's own page gives `state` and `online` twice, and the later pair, which a JSON parser keeps, is the
  sampled one: it says `running` for a queue that is down.

So the driver asks the members of a quorum queue who leads it (`/api/queues/quorum/{vhost}/{name}/status`), before and after
the count. It believes the count, 0 or not, when the same member led in the same term both times, had applied all that was in its log,
and did not answer late. Each new leader has a higher term, so a stop and a return between the two looks are seen.
Without such an answer for 10 seconds the move and its preview are refused.

The same holds for every other zero: a target that drops its oldest messages counts as the larger of the answer and the sample, and is
refused until there is a sample; a missing number is unknown; and only a `basic.get`, which the leader answers, or a
proven count ends a move with `SOURCE_EMPTY`.

### What a queue's settings do to a move

Every argument (`x-` and the name) and policy key that the source code of RabbitMQ 3.13.7, 4.0.9, 4.1.8, 4.2.9, 4.3.0 and
4.4.0, with its federation and sharding plugins, knows for a classic or quorum queue. An argument without `x-` is an application's own and is ignored.
Where an argument, a policy and an operator policy disagree, the value that is worst for the messages counts.

| Setting | On the source | On the target |
| --- | --- | --- |
| `auto_delete` | refused: the move is the last consumer, and its end deletes the queue | noticed |
| `exclusive`, `internal` | refused | refused |
| not `durable` | harmless: nothing changes for what stays | noticed |
| type | refused when it is not the one the caller named | same; noticed from quorum to classic |
| `max-length`, `max-length-bytes` | noticed when it drops its oldest: a returned message can push one out | caps the move; refused without room |
| `overflow`: `reject-publish` | harmless: the move publishes nothing here | the rest stays in the source |
| `overflow`: `reject-publish-dlx` | harmless | with a limit, refused on a classic queue; a quorum queue drops its oldest |
| `overflow`: anything else, or none | see `max-length` | drops its oldest: refused without room |
| `message-ttl` | harmless: what is held does not expire, and what is returned expires as before | noticed; refused at 0 without a dead-letter exchange |
| `expires` | harmless: the move is a consumer | noticed; refused when shorter than the call |
| `delivery-limit` | noticed; refused at 0, and below 0 before 4.0 | harmless: a new message starts at 0 |
| `delayed-retry-type`, `-min`, `-max` | noticed: what is returned is ready later | harmless |
| `single-active-consumer` | refused while there is a consumer | harmless |
| `dead-letter-exchange`, `-routing-key`, `-strategy` | harmless: an acknowledged message is not dead-lettered | harmless, except as above |
| `consumer-timeout`, `consumer-disconnected-timeout` | harmless: it ends the channel, which the outcome reports | harmless |
| `federation-upstream`, `-set`, `-pattern` | noticed: a consumer makes the queue fetch from its upstream | harmless |
| `max-priority` | harmless: the order is the one consumers see | harmless: the priority goes along |
| `max-in-memory-length`, `-bytes`, `queue-mode`, `queue-version` | harmless: where a message is stored | same |
| `queue-type`, `queue-leader-locator`, `queue-master-locator`, `quorum-initial-group-size`, `target-group-size`, `member-placement-tag` | harmless: where the queue is placed | same |
| `ha-mode`, `ha-params`, `ha-sync-mode`, `ha-sync-batch-size`, `ha-promote-on-shutdown`, `ha-promote-on-failure` | harmless: a confirm waits for the mirrors in step | same |
| `alternate-exchange`, `routing-key`, `shards-per-node`, `stream-filter-size-bytes` | harmless: for exchanges and streams, in a policy that also matches queues | same |
| any other `x-` argument or policy key | refused by its name | refused by its name |

A policy with a key that a queue type does not support, such as `max-age` or `delivery-limit` on a classic queue, does not
apply to that queue at all, so its keys never count.

## Consequences

- A queue with an argument of a plugin that is not part of RabbitMQ is refused. A deduplication plugin, for one, confirms a
  message that it drops. A new release's key is refused until the table has it.
- A quorum target that drops its oldest message and has consumers takes 11 seconds to check, because what they hold is only
  sampled. A call with less time is refused, and the refusal names 20 seconds as enough. With a longer statistics
  interval than the default of 5 seconds, that is not enough, and what they hold may be counted too low.
- A policy that changes during a move is not seen.
- A quorum target with a limit that was created or emptied a moment ago takes up to 5 seconds to check, and until then a preview says
  that it has no room or that the room is not known.
- An account that may not see who leads a quorum queue cannot move its messages.
- A move is as fast as consuming and publishing, a few thousand messages per second, and it ends with the call. It is not
  resumed: the caller starts another one for the rest.
- An interrupted move of a quorum queue uses up one delivery of the messages it held.
- When nothing is heard of a publish for a second, the driver asks on another channel whether the target is still there. A channel of
  RabbitMQ registers with a quorum queue before it first publishes to it, and when the queue is deleted at that moment, it can wait 65
  seconds for an answer (`net_ticktime` plus 5), and answers nothing meanwhile. The move then ends with `TARGET_GONE`, counts what it had
  in hand as unknown, and those messages come back to the source when the broker ends the channel.
- `TARGET_GONE` is also the end when the target exists and its node is down: RabbitMQ answers 404 for both, and the reason of the outcome
  says which it was, read from the reply text (`no queue` or, for example, `home node ... is down or inaccessible`). When RabbitMQ returned
  a message as unroutable, nothing tells them apart, and the reason names both.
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
