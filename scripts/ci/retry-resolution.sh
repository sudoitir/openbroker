#!/usr/bin/env bash
# Runs a Maven command and runs it again, at most three times in all, when it failed only because a download did not
# complete. The second and third attempts download from a mirror of Maven Central: when Central answers 429 it is
# counting the traffic of the whole network the runner shares, and asking it again makes that worse. Any other failure
# (a test, the format check, the API check) ends the run at once, so a real failure is never retried into a pass.
#
#   scripts/ci/retry-resolution.sh ./mvnw -B verify
#
# Never wrap a deploy: the mirror's settings replace the ones that hold the credentials, and a second upload is not a
# download to try again.
#
# Portable bash 3.2: no mapfile, no ${v,,}.
set -u

for arg in "$@"; do
  case "$arg" in
    deploy | deploy:* | *:deploy) echo "retry-resolution.sh does not run a deploy" >&2; exit 2 ;;
  esac
done

attempts=3
pause=${RETRY_PAUSE:-15}
mirror=$(cd "$(dirname "$0")/../.." && pwd)/.github/ci/maven-mirror.xml
# Only Maven's own resolution errors count, and the wrapper's when it cannot fetch Maven itself: a test that fails on a
# reset connection must still fail.
wrapper='^(wget|curl): Failed to fetch '
pattern='Could not transfer artifact|could not be resolved|Non-resolvable (import|parent) POM|Could not resolve (dependencies|artifact)|HTTP Status: (429|5[0-9][0-9])'
log=$(mktemp "${TMPDIR:-/tmp}/retry-resolution.XXXXXX")
trap 'rm -f "$log"' EXIT

n=1
while :; do
  if [ "$n" -eq 1 ]; then
    "$@" 2>&1 | tee "$log"
  else
    MVNW_REPOURL="https://maven-central.storage-download.googleapis.com/maven2" "$@" -s "$mirror" 2>&1 | tee "$log"
  fi
  code=${PIPESTATUS[0]}
  [ "$code" -eq 0 ] && exit 0
  [ "$n" -lt "$attempts" ] || exit "$code"
  grep -Eq "$wrapper" "$log" || grep -E '^\[ERROR\]' "$log" | grep -Eq "$pattern" || exit "$code"
  echo "::warning::attempt $n of $attempts failed on a download; trying a mirror of Maven Central in $pause seconds"
  # A failed lookup is cached as a .lastUpdated marker and would fail the next attempt the same way.
  find "$HOME/.m2/repository" -name '*.lastUpdated' -delete 2>/dev/null || true
  sleep "$pause"
  n=$((n + 1))
done
