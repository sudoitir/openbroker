# Rule: how work happens here

- One git worktree per change. Never push to `main` or force-push. A PR merges when CI is green (build, unit tests, TCK on
  the oldest and newest supported broker of each driver, japicmp). Sonar is advisory: read its bugs and vulnerabilities.
- Independent review for a risky diff: security, message loss, the public API.
- Library and API facts come from current docs (`npx ctx7@latest`), not memory.
- A driver gap is fixed in the SDK for every driver, never worked around in one driver.
