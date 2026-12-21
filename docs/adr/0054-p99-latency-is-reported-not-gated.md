# ADR-0054: The p99 latency is reported, not gated

- **Status**: accepted; amends [ADR-0016](0016-performance-budgets-are-enforced-in-ci.md)
- **Date**: 2026-12-21
- **Deciders**: Mahdi Amirabdollahi

## Context

ADR-0016 failed the build when a benchmark's p99 latency passed twice its baseline. The slowest one percent of
samples on a shared runner is decided by what else runs on the machine. The round trip measured 468 and 463
microseconds against a ceiling of 429 on two commits of main that had not touched its path, and both runs were red.

## Decision

- The budgets runner prints the p99 beside its baseline, marks it when it is above twice the baseline, records it in
  the results file, and never fails on it.
- Allocation per operation and the throughput floor stay gates, as ADR-0016 set them.

## Consequences

- A red bench job means the code allocates more or lost half its throughput.
- A change that only makes the slowest messages slower is seen by reading the table, not by a failed build.

## Alternatives considered

- **A higher ceiling.** It moves the line without making the number depend on the code.
- **A dedicated machine for the benchmarks.** It would make the number mean something, and cost a machine to keep.
