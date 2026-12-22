# Security

## Supported versions

Fixes go into the newest release. While OpenBroker is `0.x`, older releases get none, so stay on the newest.

## Report a vulnerability

Use **Report a vulnerability** on the repository's
[Security tab](https://github.com/sudoitir/openbroker/security/advisories/new). It opens a private report that only the
maintainers see. Please do not open a public issue.

Say which version and which broker, what an attacker can do, and how to reproduce it. You get an answer within a week.

## What a driver promises

- TLS verifies the certificate and the host name unless the caller's TLS material turns the host name check off. The
  certificate is always checked. Kafka and https management endpoints check the host name regardless.
- Passwords, tokens and options marked sensitive do not appear in logs, exceptions or `toString()`.
- Redirects are not followed, responses have a size limit, and message bodies are never deserialized as Java objects.

Every driver is tested against these with a real broker. A gap in one of them is a vulnerability: please report it.

## Verify a download

Each jar on Maven Central is built by this repository's release workflow, which signs a record of the build
([provenance](https://docs.github.com/actions/security-for-github-actions/using-artifact-attestations)). With the GitHub
CLI, on a jar you downloaded:

```bash
gh attestation verify openbroker-api-0.23.1.jar --repo sudoitir/openbroker \
  --signer-workflow sudoitir/openbroker/.github/workflows/release.yml
```

It succeeds only for the exact bytes that workflow built. Every file on Central also has a GPG signature (`.asc`).

Releases after 0.23.1 are attested for their POMs too, and carry a CycloneDX list of what each module depends on at run time,
`openbroker-<module>-<version>.cdx.json`, on their [GitHub release](https://github.com/sudoitir/openbroker/releases).
