# ADR-0059: Artemis moves the first messages by their ids

- **Status**: accepted; adds to [ADR-0056](0056-a-queue-is-moved-by-consuming-and-publishing-with-a-stated-guarantee.md)
- **Date**: 2026-12-24
- **Deciders**: Mahdi Amirabdollahi

## Context

Artemis has a `moveMessages` operation that takes a filter and a number of messages. Tried on both ends of the supported range, it
does not keep to that number, and it loses sight of messages:

| Asked for | 2.33.0 | 2.57.0 |
| --- | --- | --- |
| 2 of 3 ready and 4 scheduled messages | moves 6 | moves 2 |
| 3 of 1 ready and 4 scheduled messages | moves 5 | moves 3; the 2 others are in neither queue until the broker restarts |
| 5 of 200 messages in a paged queue | moves 188 | moves 5 |

Some targets lose messages however they are moved, on both versions:

| Target | What the broker does |
| --- | --- |
| address full, `DROP` | answers that it moved the message, and drops it |
| address full, `FAIL` | refuses the message and keeps it, counted as delivering, from the source's consumers until it restarts |

By the broker's source it also drops what is moved to a disabled queue, and to a purge-on-no-consumers queue without a consumer.

## Decision

- **A move with a maximum lists the messages at the front and moves them by id**, 50 at a time, until it has the maximum or the queue
  has no more. Moving one message is one transaction of the broker, so `mayRepeat` is false. A message is never in both queues, whatever
  interrupts the move; those whose answer never came are counted as unknown.
- **Scheduled messages are not moved.** They are not at the front of the queue, and a browse does not list them.
- **It is for one node.** Each node has its own first messages, so a scope of several nodes is refused.
- **A target that can lose messages is refused before any is taken**: a `DROP` or `FAIL` policy for a full address, page store or disk,
  a ring queue, a last-value queue, a disabled queue, and a purge-on-no-consumers queue without a consumer. It does not
  matter whether it is full now, because the room can be used up while the move runs.
- **Only a move takes a maximum.** The others are refused with `UNIMPLEMENTED`.

## Consequences

- A move costs two requests for 50 messages, where the broker's own operation costs one for all of them.
- Up to 2.44 at least, the broker does not find a paged message by its id. A move from such a queue can end with `PARTIAL` before the
  maximum, and goes on when it is called again.
- A non-destructive queue gives its messages back when the broker restarts, and then they are in both queues. The driver refuses one that is
  non-destructive by its address settings. Artemis does not tell when it is so by its own configuration.
- Moves without a maximum still use the broker's operation and do not check the target.
