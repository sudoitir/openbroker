# ADR-0048: A release is run through the workflow by whoever holds the rights

- **Status**: accepted; supersedes [ADR-0009](0009-a-maintainer-runs-each-release.md); amended by
  [ADR-0055](0055-a-release-runs-the-whole-matrix-and-a-pull-request-most-of-it.md): a release verifies the commit first
- **Date**: 2026-12-16
- **Deciders**: Mahdi Amirabdollahi

## Context

ADR-0009 made a release a run of the `Release` workflow, started by a maintainer. Releases are now also started by
automation acting for someone who holds the rights to run the workflow, and the specification still said that the
SDK is released from a version tag, which ADR-0009 had already replaced. What matters is that a release is one
deliberate, authorised run, not who or what presses the button.

## Decision

A release is a run of the `Release` workflow on `main` with the version (`gh workflow run release.yml -f
version=X.Y.Z`), started by whoever holds the rights to run it, in person or through a tool acting for them.

- The run refuses any ref but `main`, a version that is not `X.Y.Z`, and a version whose tag exists.
- It publishes every module at that version, attests the jars, then tags the commit `vX.Y.Z` and creates the
  GitHub release. A tag records a release and never causes one.
- Runs do not overlap.

## Consequences

- Nothing reaches Maven Central without a deliberate run, so merges cost no part of the namespace's allowance.
- The specification, `CLAUDE.md` and the workflow comments say the same thing.
- A failed run leaves no tag, so the same version can be run again once the cause is fixed.

## Alternatives considered

- **Keep ADR-0009's wording**: it names one role, which no longer describes how runs are started.
- **A tag trigger**: a stray or repeated tag would publish without a decision.
