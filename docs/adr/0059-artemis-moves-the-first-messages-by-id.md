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

Some targets lose messages however they are moved, one by one or all at once, on both versions. Of 40 messages moved at once to a target
that was full with `DROP`, the broker said 40 and 9 arrived:

| Target | What the broker does |
| --- | --- |
| address full, `DROP` | answers that it moved the message, and drops it |
| address full, `FAIL` | refuses the message and keeps it, counted as delivering, from the source's consumers until it restarts |

A copy, a dead-lettering and a retry go the same way, to the target, to the queues of the dead-letter address, and to the queue that each
message came from. Of 20 messages, the broker said that it dead-lettered or retried 20, and 9 arrived. It also loses messages without
a full address:

| What | What the broker does |
| --- | --- |
| a move to a disabled queue | says that it moved all, and drops all |
| dead-lettering without a dead-letter address | 2.57.0 deletes the messages and gives their number; 2.33.0 gives the number and keeps them |
| dead-lettering to an address without a queue | deletes a message chosen by id on both; for all at once, 2.57.0 deletes them and 2.33.0 keeps them |

By the broker's source it also drops what is moved to a purge-on-no-consumers queue without a consumer.

A retry sends a message to its original address, and there to the queue it came from. A dead-lettering sends it to every multicast
queue of the dead-letter address and to one of its anycast queues, but not to those whose filter does not match. So more can go wrong:

| What | What the broker does |
| --- | --- |
| a retry when the original queue is gone, or the message has no origin | keeps the message, and answers that it retried it |
| a retry when the original queue is now on another address | sends the message to the old address, where nothing takes it |
| a dead-lettering when every queue of the address has a filter that does not match | deletes the message and answers that it dead-lettered it |
| an exclusive divert on the original or the dead-letter address | sends the messages to the divert, not to the queues |

`listMessages` looks at the first 200 messages of a queue only (`management-browse-page-size`), and before 2.50 `countMessages` with a
filter or a group does too, so neither can show that a message is not there. `browse` with a page and a filter reads the whole queue.

## Decision

- **A move with a maximum lists the messages at the front and moves them by id**, 50 at a time, until it has the maximum or the queue
  has no more. Moving one message is one transaction of the broker, so `mayRepeat` is false. A message is never in both queues, whatever
  interrupts the move; those whose answer never came are counted as unknown.
- **Scheduled messages are not moved.** They are not at the front of the queue, and a browse does not list them.
- **It is for one node.** Each node has its own first messages, so a scope of several nodes is refused.
- **A target that can lose messages is refused before any is taken**: a `DROP` or `FAIL` policy for a full address, page store or disk,
  a ring queue, a last-value queue, a disabled queue, and a purge-on-no-consumers queue without a consumer. It does not
  matter whether it is full now, because the room can be used up while the move runs.
- **Every action that sends messages somewhere is checked like this**, with a maximum or without: a move, a copy, a dead-lettering and
  a retry.
- **A dead-lettering needs one queue that is sure to take and keep every message**: a safe multicast queue without a filter, or
  anycast queues that are all safe, one of them without a filter. The preview names the others. The queue that the broker creates by
  itself counts too, but it takes only messages that were sent to the address, not those sent to `address::queue`. The broker looks
  for that queue by its name alone: when it is on another address, such as an earlier dead-letter address, none is created, and it
  is as on an address without a queue. So that is refused, and also when the defaults of the dead-letter address would make the
  new queue a ring queue, a last-value queue or one that is purged without consumers.
- **A retry is refused when one of the queues that its messages came from is unsafe**, is on another address by now, or has an
  exclusive divert before it. Messages chosen by id are retried all the same when a browse finds each of them among those from a safe
  queue. The broker's groups are only a start, also because 2.33.0 does not name the queue of an AMQP message in them: a browse is asked
  for the first message whose origin is not known yet, until there is none.
- **Messages chosen for a retry are looked for among the first 1,000 of the queue**, a page at a time, and each says there where it came
  from. Only when one is not there are the origins of the whole queue looked for. Artemis has no filter on the id of a message.
- **All messages of a queue with fewer than 200, none of them scheduled, are retried by id**, and so are those that match a filter. Their
  ids are listed before the origins are looked for, so what arrives in between is not retried unchecked. By id the broker retries about
  250 messages a second, measured on both versions, against 20,000 in half a second with its own operation. So a longer queue is retried
  with that one.
- **A retry names the messages that stay**, because their queue is gone or unknown, as not done, the first 1,000 of them by id. The
  others are then retried by id, because the broker's operation for all of them counts those that it leaves in place, and by its source
  loses sight of a scheduled one among them.
- **An exclusive divert is refused by its name**, and not followed to where it sends.
- **An action by id whose answer is lost counts those messages as unknown**, as a move with a maximum does.
- **What matches a filter is counted in the whole queue**, also before 2.50. The driver asks whether there is one more match than the
  broker counted. When there is, one can have arrived since, so the broker counts once more: a number above its page size proves that it
  counts all. Otherwise the driver searches for the last match: 17 reads for 100,000 messages, each of about 0.04 seconds in memory.
  After half of the call's time it stops, or after three quarters when a read is under way, and the count is unavailable with "at least" in
  its reason. It says the same when one read outlasts the connection's own timeout. The page size is part of the address settings from
  2.32 on, and the oldest supported broker is 2.33. Groups by a field have no such search. When there are more messages than the broker
  grouped, they are refused with `UNIMPLEMENTED` for that node. An account that may not read the address settings gets the search, and groups only of all messages.
- **Only a move takes a maximum.** The others are refused with `UNIMPLEMENTED`.

## Consequences

- A move costs two requests for 50 messages, where the broker's own operation costs one for all of them.
- Up to 2.44 at least, the broker does not find a paged message by its id. A move from such a queue can end with `PARTIAL` before the
  maximum, and goes on when it is called again.
- **A non-destructive queue can give a moved message twice, and the driver cannot always tell.** Such a queue gives its messages back when
  the broker restarts, and then they are in both queues. The driver refuses a move with a maximum from one that is non-destructive by its
  address settings. Artemis does not tell when only the queue itself is set so; then `mayRepeat` is false although a message can
  repeat after a restart. When a message that was moved is listed again before that, the move ends and says `mayRepeat`.
- An action without a maximum costs a few more requests, and one that worked by luck, because the target had room, is refused.
- **A filter makes the broker read the queue.** Each round of a move reads from the front to the 50th match, so when the matches are far
  back, every 50 messages cost a pass over what is before them. The number that match is counted, which reads the whole queue, only for a
  preview or when the move ends early. On a paged queue these reads load pages from disk while consumers wait for them. This was not
  measured on a large queue.
- **A retry of all messages reads the queue at least twice before it starts**: to group its messages, and to see that no other origin is
  among them. That is fast in memory: one message at the end of 100,000 was retried in 0.07 to 0.14 seconds with two such reads. A
  paged queue is read from disk, which was not measured. Where some must stay or are unsafe, or the
  queue has messages that are scheduled or held by a consumer, chosen messages behind the first 1,000 are looked for page by page, 200 at
  a time, and each page starts at the front again: on both versions one behind 50,000 others took five seconds, and one behind
  100,000 passed the deadline of ten seconds, after which nothing was retried.
- A copy, or a retry with a filter, acts on ids and takes up to 20,000 of them; more are refused before the first. The same
  goes for a retry of all messages when some must stay. In the ten seconds that a call has by default the broker does some 2,500, and
  the outcome then names the others.
- **A list of more than one page can miss a message.** Each page starts at the front again, so when another consumer takes messages from there
  in between, the ones behind move up past the page. The outcome then says `COMPLETE` for those it listed, and gives what is left as an
  estimate. A message that is put back at the front is listed twice, and acted on once.
- **Messages that arrive while a queue of 200 or more is checked are retried with it.** The broker's operation for all messages takes them
  whatever their origin, so one that comes from an unsafe queue in that moment can be lost.
- **A queue on a wildcard address is checked by its own address.** A retry sends a message to the address it was first sent to, such as
  `orders.eu` for a queue on `orders.#`. An exclusive divert on an address that the wildcard covers is found and refused, but the settings
  of each such address are not read: when `orders.eu` has a policy of its own that drops messages, a retry can lose them. Two wildcards
  that only overlap, as in `a.*` and `*.b`, are not matched with each other either.
- **A queue that moved from one wildcard address to another is not noticed**, as from `a.#` to `b.#`. Any original address counts as one that
  reaches a queue on a wildcard address, so its messages are sent to `a.x`, where nothing may take them any more.
- **Scheduled messages in a dead-letter queue are not seen by the check of a retry**, because a browse does not list them. The broker's
  operation for all messages takes them along, whatever their origin.
- **A chosen message that is not found is named and not retried.** It was taken, or it is scheduled or held by a consumer, which a browse
  does not show, or the queue changed while it was read. The broker would lose one from an unsafe queue, and count one that stays as
  retried. The other chosen ones are retried. Only when every message came from a safe queue, and the queue has none that is scheduled or
  held by a consumer, before and after that was read, are they retried without being looked for. That narrows the gap and does not close
  it: a consumer can take a message and give it back in between, and that one is then retried unchecked.
- **Each read of a count holds the management lock of the broker**, so other management calls of all clients wait for it, one read at a time. On a
  paged queue each read loads the pages from the front again. A count of a long queue with a filter is not for a short refresh interval.
- **What changes between the check and the action cannot be closed off.** Artemis has no operation that does both, so a queue that is
  disabled, a policy that is changed or a divert that is added in between can still lose messages.
- Not checked: whether the filter of an original queue was changed since, and the other anycast queues on an original address, which can
  take a retried message when that address and its queue have the same name.
