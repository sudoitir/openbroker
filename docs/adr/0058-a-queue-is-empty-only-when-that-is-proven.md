# ADR-0058: A RabbitMQ queue is empty only when that is proven

- **Status**: accepted; extends what [ADR-0056](0056-a-queue-is-moved-by-consuming-and-publishing-with-a-stated-guarantee.md) says of a move to counts, deletes and purges
- **Date**: 2026-12-24
- **Deciders**: Mahdi Amirabdollahi

## Context

RabbitMQ says "no messages" in four cases where there are some. Each was seen on 3.13.7 and 4.4.0:

| Where | When it is wrong |
| --- | --- |
| Passive declare of a quorum queue | its leader needs more than 250 ms |
| Passive declare of a quorum queue | it has no leader; the answer comes at once |
| Management's statistics, for every type | for up to 10 seconds after messages came, 8 seen for a stream; a new queue has no number at all |
| Passive declare of a stream | it repeats that sample |

The driver counted with the first two, and decided from the third whether a quorum queue or a stream is empty. The broker's own
`if-empty` did not make up for it:

| Type | What the broker does with `if-empty` and `if-unused` |
| --- | --- |
| classic | checks them, but `if-empty` sees the ready messages only, not those that a consumer or a `basic.get` holds |
| quorum | refuses the delete |
| stream | takes no notice of them, and deletes the stream with its messages |

So a delete that was to happen only when the queue is empty deleted queues with messages in them. The broker knows a queue by its
name alone, so a stream that the caller had named as a classic queue was deleted like that too.

## Decision

- **A quorum queue's 0 needs a leader**, the same one before and after the answer, as ADR-0056 says. Otherwise the count is the
  sample's, as an estimate, or unavailable. It is never 0.
- **A queue has to be the kind that its id says.** A count, a purge and a delete of one that is named as another kind are refused.
- **`Delete` with `ifEmpty` needs an exact 0**, with what consumers hold. What cannot be told is refused with its reason. A classic or
  quorum queue with consumers is refused as well, because what they hold is only in the sample.
- **A stream is looked at twice, 11 seconds apart.** One whose writer does not answer delivers nothing, like an empty one, and was
  deleted with its messages on both releases. The second sample shows what it held at the first look: the broker counts every 5
  seconds, and management asks it every 5 seconds, so a sample is 8 to 10 seconds old at worst. This is so by the default
  `collect_statistics_interval`; with a longer one, 11 seconds are not enough. A deadline that is too short, as the default one
  is, is refused with the time that is needed.
- **Both samples are no proof without a read.** What came between the looks can be missing in the second one, so the stream also has to be
  read over AMQP then.
- **An answer is compared with the fastest of three others** to tell a slow queue from a slow connection.
- **A purge reports how many messages were ready just before it**, asked of the queue, and no number when that is not known.
- A classic queue answers for itself, and the broker's `if-empty` is sent as well: it is checked at the moment of the delete.

## Consequences

- After a queue was emptied, its count is an estimate for up to 10 seconds, because somebody may hold what was in it, and it is
  not deleted as empty. While it has consumers, its count is always an estimate.
- Without an AMQP endpoint a quorum queue or a stream is never deleted as empty. A classic queue is then decided by the sample and
  the broker's own condition, so messages that somebody took up to 10 seconds ago can be missed. A delete without the condition works.
- Who took a message without being a consumer (`basic.get`) less than 10 seconds ago, from a queue that no sample saw filled, is not
  seen, and the queue can then be deleted as empty.
- The count of a stream that delivers nothing for a second, and has no sampled messages, is an estimate of 0.
- Messages that come between the check and the delete are lost, as with any check before an action.
