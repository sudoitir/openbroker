# ADR-0057: A peek is its own call and states what it does to the messages

- **Status**: accepted; adds to [ADR-0033](0033-the-rabbitmq-mapping-browse-only-on-streams.md), whose rule on browsing stays
- **Date**: 2026-12-24
- **Deciders**: Mahdi Amirabdollahi

## Context

Operators want to see what is in a queue. RabbitMQ shows a classic or quorum queue's messages only to someone who takes
them, so `browse` is refused there, and people use the management page's "get messages", which takes and requeues. That is
harmless on some queues and loses messages on others. On a quorum queue, with one `basic.get` and return per round:

| Release | Return by nack | Return by closing the channel | What a limit of -1 means |
| --- | --- | --- | --- |
| 3.13.7 | counted; the messages go to the back | counted; the order stays | dropped at the first return |
| 4.2.9 | counted | counted | no limit |
| 4.4.0 | not counted | counted | no limit |

This is what the queue counts towards its limit. The next consumer is told of one more delivery on every release, in
`x-delivery-count` or `x-acquired-count`, on 4.4 also after a nack. An application that gives up on a message by
that number drops it earlier because somebody looked.

A counted return is a delivery. The queue drops or dead-letters a message beyond its delivery limit, which is 20 by default
from 4.0 and not set on 3.13. A classic queue counts nothing and puts a message back in its place. Every return marks the
message redelivered. From 4.4 a queue with a retry delay for all returns hides the messages for that time.

## Decision

- **`Messages.peek` is apart from `browse`**, with its own verb and capability, `PEEK`. `browse` keeps its promise that
  it changes nothing, on every system. A system that can browse does not declare `PEEK`.
- **At most 20 messages**, and on RabbitMQ no further one after 16 MiB: nobody else gets them while they are shown.
- **Effects are named** in `PeekEffect`. `REDELIVERED` is what a peek is, and `DELIVERY_COUNTED` is reported for every
  quorum queue. `DELIVERY_LIMIT_USED` and `DELAYED` have to be accepted in the request, or the call is refused before it takes a message, with the effects in the error.
- **No consent covers certain loss.** Where the first return drops the message, the peek is refused: a limit of 0 where a
  nack is counted, and a negative limit before 4.0.
- **The way back depends on the release**: a nack where it was tested not to count (4.4) and on classic queues, else
  closing the channel, which counts no more and keeps the order. A release that was not tested is taken to count.

- **A queue is what the broker says it is.** A stream named as a classic queue answers a get by closing the connection, which
  others share, so a peek at a queue of another or an unknown type is refused before it takes a message.

## Consequences

- With the defaults of 4.0 to 4.3, a peek at a quorum queue asks for consent. That is the point: the 21st loses messages.
- A connection that is lost during a peek counts as a delivery on every release. The result says so when messages were shown;
  a call that fails at its deadline cannot. A limit of 0 on 4.4 therefore needs consent.
- A quorum queue with a single active consumer refuses `basic.get`, so it cannot be peeked at. A classic one can.
- Consumers can get the messages behind the ones shown first, so a peek at a queue in use can change the order in which
  its messages are handled, also with a single active consumer.
- The driver reads what is set on the queue just before the peek, not a sample, as a move does
  ([ADR-0056](0056-a-queue-is-moved-by-consuming-and-publishing-with-a-stated-guarantee.md)). A policy that changes in
  between is not seen. When the policies of a quorum queue cannot be read, the peek is refused whatever is accepted.

## Alternatives considered

- **Widening `browse`** with a flag. Rejected: a caller that browses any system would have to know which one marks messages.
- **The management API's get.** Rejected: it returns by nack or reject, with the same effects, and needs another
  permission and an encoding for the body.
