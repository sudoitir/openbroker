# Contributing

Thank you for helping. OpenBroker is one Java SDK and one vocabulary for every message broker; read [CLAUDE.md](CLAUDE.md)
for the rules every change follows (framework-free, neutral names, honest results).

## Build

Java 25 and the Maven wrapper:

```bash
./mvnw -DskipTests install     # build and install every module
./mvnw process-sources         # format the sources (Palantir)
```

`./mvnw verify` also runs the TCK against real brokers with Testcontainers, so it needs Docker and is slow. CI runs it on
every pull request; on a workstation run only the part you changed.

## Run one test

```bash
./mvnw -pl openbroker-api test -Dtest=<Class>
```

A TCK class against one broker image is described in [docs/writing-a-driver.md](docs/writing-a-driver.md#running-the-tck).

## Commits and pull requests

Commits follow [Conventional Commits](https://www.conventionalcommits.org/en/v1.0.0/), in the imperative mood with no trailing
period: `type(scope): description`, where the scope names a module or area (`api`, `kafka`, `tck`, `build`). `feat`, `fix`,
`perf`, `security` and `remove` describe what an adopter sees, so write their body for the release notes. A breaking API change
carries `!` and a `BREAKING CHANGE:` paragraph with the migration. Open a pull request against `main`; it merges when CI is green.

## Decisions

A significant decision gets an ADR in [docs/adr/](docs/adr/README.md), written from [the template](docs/adr/000-template.md) with the next free
number. An accepted ADR is superseded by a new one, never edited. A driver gap is fixed in the SDK for every driver, never worked around in one driver.

## A new driver

A new driver lands with a passing TCK for the capabilities it declares, run against a real broker. See
[docs/writing-a-driver.md](docs/writing-a-driver.md).
