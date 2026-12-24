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
| Management's statistics, for every type | for up to 5 seconds after messages came; a new queue has no number at all |
| Passive declare of a stream | it repeats that sample |

The driver counted with the first two, and decided from the third whether a quorum queue or a stream is empty. The broker
refuses `if-empty` for those types, so nothing else stopped a delete that was to happen only when the queue is empty: it
deleted queues with messages in them.

## Decision

- **A quorum queue's 0 needs a leader**, the same one before and after the answer, as ADR-0056 says. Otherwise the count is the
  sample's, as an estimate, or unavailable. It is never 0.
- **`Delete` with `ifEmpty` needs an exact 0** on a quorum queue or a stream. What cannot be told is refused with its reason. A
  quorum queue with consumers is refused as well, because what they hold is only in the sample. A stream is read from its start.
- **A purge reports how many messages were ready just before it**, asked of the queue, and no number when that is not known.
- A classic queue answers for itself, and the broker checks `if-empty` there.

## Consequences

- After a quorum queue was emptied, its count is an estimate for up to 5 seconds, because somebody may hold what was in it, and it is
  not deleted as empty.
- Without an AMQP endpoint a quorum queue or a stream is never deleted as empty. A delete without the condition works.
- Who took a message without being a consumer (`basic.get`) in the last 5 seconds, from a queue that no sample saw filled, is not
  seen, and the queue can then be deleted as empty.
- A stream that delivers nothing for a second, and has no sampled messages, counts as empty.
- Messages that come between the check and the delete are lost, as with any check before an action.
