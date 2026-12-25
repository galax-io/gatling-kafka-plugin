#!/usr/bin/env bash
# trivy_workflow_test.sh — contract of the thin Trivy caller.
# The implementation lives in galax-io/.github (reusable-trivy.yml), pinned by a 40-char commit SHA.
# shellcheck disable=SC2016 # the patterns hold the text of a workflow, `${{ }}` as written there
set -euo pipefail

ROOT=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
WORKFLOW="$ROOT/.github/workflows/trivy.yml"

pass=0
fail=0
check() {
  local description=$1
  shift
  if "$@"; then
    printf '  PASS %s\n' "$description"
    pass=$((pass + 1))
  else
    printf '  FAIL %s\n' "$description" >&2
    fail=$((fail + 1))
  fi
}
contains() { [ -f "$1" ] && grep -Eq -- "$2" "$1"; }
lacks() { [ -f "$1" ] && ! grep -Eq -- "$2" "$1"; }

check 'the trivy workflow exists' test -f "$WORKFLOW"
check 'it runs on pull requests' contains "$WORKFLOW" '^  pull_request:'
check 'it runs on pushes to main' bash -c 'awk "/^  push:/ {on=1; next} on && /^  [a-z]/ {exit} on" "$1" | grep -q "branches: \[main\]"' _ "$WORKFLOW"
check 'it runs on a weekly schedule' contains "$WORKFLOW" '^ +- cron: '\''0 6 \* \* 1'\''$'
check 'it never uses pull_request_target' lacks "$WORKFLOW" 'pull_request_target'
check 'it reads the repository and writes nothing' contains "$WORKFLOW" '^  contents: read$'
check 'it asks for no other permission' bash -c '[ "$(grep -cE "^  [a-z-]+: (read|write)$" "$1")" -eq 1 ]' _ "$WORKFLOW"
check 'it references no secrets' lacks "$WORKFLOW" '\$\{\{ *secrets\.'
check 'it calls reusable-trivy.yml pinned by a 40-char SHA with version comment' \
  contains "$WORKFLOW" 'uses: galax-io/\.github/\.github/workflows/reusable-trivy\.yml@[0-9a-f]{40} # v[0-9]+\.[0-9]+\.[0-9]+$'
check 'it passes the organisation runner variable with ubuntu-latest fallback' \
  contains "$WORKFLOW" "runner: \\$\\{\\{ vars\\.CI_RUNNER \\|\\| 'ubuntu-latest' \\}\\}"

printf '%s passed, %s failed\n' "$pass" "$fail"
[ "$fail" -eq 0 ]
