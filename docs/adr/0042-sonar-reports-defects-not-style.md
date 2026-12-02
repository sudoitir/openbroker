# ADR-0042: Sonar reports defects, not style

- **Status**: accepted
- **Date**: 2026-12-02
- **Deciders**: Mahdi Amirabdollahi

## Context

The project's SonarQube Cloud analysis listed 532 open issues. Almost all were code smells that measure size or
taste: variables deliberately named `ignored` (S1481, S7467), a constant beside a field of the same name in
different case (S1845, rated BLOCKER), empty methods in test doubles (S1186), cognitive complexity (S3776),
duplicated string literals (S1192), "use a record" (S6878). Satisfying one means a refactor that defends no
behaviour, so every pull request spent effort on findings that were not bugs, while the few findings that were
bugs or vulnerabilities were buried among them. Checking those by hand showed that the ones Sonar types as bugs
were false positives here: an interrupt restored inside a helper, assertions in a shared check, a constant `int`
product.

The quality gate ("Sonar way") already fails on a new bug, a new vulnerability, an unreviewed security hotspot,
duplication above 3% and a debt rating worse than A. Sonar stays advisory in CI (it does not gate `ci-ok`).

## Decision

**We will scope out the code-smell rules that measure size, style or modern-Java taste, and keep every rule that
can point at a defect.**

- `pom.xml` ignores, for the whole repository (`sonar.issue.ignore.multicriteria`, one entry per rule, each
  named `smell<number>`), these Java rules: S3776, S107, S135, S1141, S1186, S112, S1130, S3398 (size and
  shape); S1192, S1845, S1481, S7467, S1700, S1488, S1940, S3626, S1905, S3358 (style and naming this project's
  conventions contradict); S6878, S6206, S6885, S4349, S6539 (modern-Java suggestions); S5778, S5838, S2925, S6068 (test style).
- Everything else stays on: all bug and vulnerability rules, hotspots, and the smells that can hide a defect
  (S1854 dead stores, S108 empty blocks, S1871 identical branches, S1172 unused parameters, S4144 identical methods, S1948 serialisation, S2386 mutable
  statics, S106 standard output, S1181, S2699).
- A pull request is done when its quality gate is green and it adds no issue Sonar types as a bug or a
  vulnerability. A smell that points at a real defect is fixed like any bug; the rest are not chased. A false
  positive among the rules that stay is marked false positive in SonarQube Cloud with the reason.
- `openbroker-tck/src/main/java` keeps its S5960 scoping, since the TCK ships assertions as main code.

## Consequences

- The issue list is short enough to read, and an entry in it is worth a look.
- A style regression no longer shows up. The formatter, the compiler's lint and review catch most of what the
  scoped rules did; a rule can be switched back on by deleting its `smell<number>` entry.
- Existing open issues of the scoped rules are closed in SonarQube Cloud; `main`'s next analysis drops them.
- SonarQube Cloud's Automatic Analysis is on for this project, and it does not read `pom.xml`. CI's `sonar` job
  fails against it ("You are running CI analysis while Automatic Analysis is enabled"), so the scoping above takes
  effect only once Automatic Analysis is turned off (Administration, Analysis Method). CI's analysis, which also
  carries the coverage reports, is then the one that counts. Until then the issues already closed stay closed,
  and new smells keep appearing in the list.

## Alternatives considered

- **Deactivate the rules in the quality profile.** It is the same effect, but it lives in the hosted service, off
  the repository, and applies to every project of the organisation.
- **Keep fixing every finding.** Rejected: the cost is a refactor per finding, and the gate was never failing on
  them.
- **Raise the thresholds (complexity, parameters) instead.** The rules' parameters can only be changed in a
  quality profile, not per repository.
