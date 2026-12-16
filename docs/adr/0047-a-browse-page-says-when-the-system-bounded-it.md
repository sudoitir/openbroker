# ADR-0047: A browse page says when the system bounded it

- **Status**: accepted
- **Date**: 2026-12-16
- **Deciders**: Mahdi Amirabdollahi

## Context

A system can end a browse at a limit of its own while more messages remain. ActiveMQ Classic's queue browser reads
from the head and stops at the destination's `maxBrowsePageSize`; a cursor cannot reach further. A
`BrowsePage(messages, next, total)` could not tell that apart from the end of the queue, so a caller would either
believe it had seen everything or a driver would have to guess from the totals.

## Decision

`BrowsePage` gains a component `Optional<BrowseBound> bound`. `BrowseBound(reason, Optional<Remedy> remedy)`,
marked incubating, is present when the system ended the page for its own limit, and names the limit and, where the
system can be changed, the change that widens it. A page that the request's size or the subscription's end ended
carries no bound. The three-argument constructor stays and means "not bounded".

## Consequences

- A caller can show "the broker browses only the first N messages" with the configuration that changes it.
- Drivers that never bound a page change nothing.
- Breaking for record patterns: `BrowsePage(var m, var n, var t)` must add the fourth component. Released as a
  minor version while `0.x`.

## Alternatives considered

- **Infer the bound from `total` and the page size**: a guess, and wrong when messages arrive during the browse.
- **Browse through Jolokia instead**: it would make browse depend on management, which is often locked.
- **A TCK case**: the TCK cannot make a system bound a browse in general; the Classic driver proves it in its own
  integration test.
