#!/usr/bin/env bash
# Builds every module without its tests and compares each published one with the last release, the highest vX.Y.Z tag
# of origin: the release workflow tags only once Maven Central serves the version. The API may not break without the
# right version bump (SemVer; the minor version while 0.x, ADR-0008).
#
#   scripts/ci/api-check.sh [version]
#
# The version is the one about to be released; without it, the poms' version.
set -euo pipefail
cd "$(dirname "$0")/../.."

previous=$(git ls-remote --tags --refs origin 'v*' | sed 's#.*/v##' | grep -E '^[0-9]+\.[0-9]+\.[0-9]+$' | sort -V | tail -n 1) || true
[ -n "$previous" ] || { echo "origin has no vX.Y.Z tag, so there is no release to compare with." >&2; exit 1; }
current=${1:-}
if [ -z "$current" ]; then
  # The parent's own version: the first <version> of the root pom.
  current=$(sed -n 's#.*<version>\(.*\)</version>.*#\1#p' pom.xml | head -n 1)
fi

major() { echo "$1" | cut -d. -f1; }
minor() { echo "$1" | cut -d. -f2; }
strict=true
if [ "$(major "$previous")" = 0 ] \
  && { [ "$(major "$current")" -gt 0 ] || [ "$(minor "$current")" -gt "$(minor "$previous")" ]; }; then
  echo "$previous -> $current raises the major or minor version: breaking changes are declared."
  strict=false
else
  echo "$previous -> $current: a breaking change fails the build."
fi
exec scripts/ci/retry-resolution.sh ./mvnw -B -Papi-check -DskipTests \
  -Dopenbroker.previous.version="$previous" -Dopenbroker.api.strictZero="$strict" verify
