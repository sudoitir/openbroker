# ADR-0055: A release runs the whole matrix, a pull request most of it

- **Status**: accepted; amends [ADR-0017](0017-chaos-is-part-of-the-tck.md) and
  [ADR-0048](0048-a-release-is-run-through-the-workflow-by-whoever-holds-the-rights.md)
- **Date**: 2026-12-21
- **Deciders**: Mahdi Amirabdollahi

## Context

The release workflow built and published without running a test, and relied on the pull request's checks. Several
releases went out before main's own run had finished, or after it had failed. At the same time every pull request
started more jobs than the runners take at once, for broker versions that lie between two others under test.

## Decision

- One workflow (`verify.yml`) holds the verification, and one file (`.github/ci/matrix.json`) the broker images.
- A pull request runs the TCK on the oldest and the newest supported broker of each driver, the tests that need a
  Kafka release of their own, Kafka 3.9, and chaos on the newest broker of each driver.
- A release runs every row first, the ones marked `full` included: Kafka 3.0 and 4.0, and chaos on the oldest
  Artemis and ActiveMQ Classic. Nothing is uploaded unless all of them pass, and no input skips them.
- A push to main builds and checks the API only. Main takes only pull requests that were verified on top of it.
- The API is compared with the highest release tag, read from the repository. A release compares its own version, so a
  patch release that breaks the API is refused.
- Re-running a release that failed after the upload finishes the tag and the GitHub release without uploading or
  attesting again. A new run for a version that Maven Central already serves is refused: main may have moved, and the
  tag would name a commit that was never published.

## Consequences

- A release takes as long as the slowest row more, and a failing test holds it back. The failed job is run again;
  there is no way around it.
- A fault that shows only on a middle version, or only in chaos on an oldest broker, is found at the release instead
  of on the pull request.

## Alternatives considered

- **The whole matrix every night.** The release needs it anyway, and a nightly failure has no owner.
- **Trusting main's last run.** Main does not run the brokers, and a release may start before the run ends.
