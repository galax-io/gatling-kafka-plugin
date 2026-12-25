#!/usr/bin/env bash
# secrets_workflow_test.sh — what the secrets workflow promises (BCKLG-1303, BCKLG-1609): every pull request is
# scanned for secrets in its commits, whatever they change, and a run started by hand scans the whole history.
# The implementation lives in galax-io/.github (reusable-secrets.yml), pinned by a 40-char commit SHA.
# shellcheck disable=SC2016 # the patterns hold the text of a workflow, `${{ }}` as written there
set -euo pipefail

ROOT=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
WORKFLOW="$ROOT/.github/workflows/secrets.yml"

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

check 'the secrets workflow exists' test -f "$WORKFLOW"
check 'every pull request starts it, with no path filter' contains "$WORKFLOW" '^  pull_request:'
check 'it has no path filter: a secret in a document is as leaked' lacks "$WORKFLOW" '^ +paths(-ignore)?:'
check 'it can be started by hand, for the whole history' contains "$WORKFLOW" '^  workflow_dispatch:'
check 'it never runs the code of a fork with the rights of the base' lacks "$WORKFLOW" 'pull_request_target'
check 'it reads the repository and writes nothing' contains "$WORKFLOW" '^  contents: read$'
check 'it asks for no other permission' bash -c '[ "$(grep -cE "^  [a-z-]+: (read|write)$" "$1")" -eq 1 ]' _ "$WORKFLOW"
check 'no secret of the organisation is given to it' lacks "$WORKFLOW" '\$\{\{ *secrets\.'
check 'it calls reusable-secrets.yml pinned by a 40-char SHA with version comment' \
  contains "$WORKFLOW" 'uses: galax-io/\.github/\.github/workflows/reusable-secrets\.yml@[0-9a-f]{40} # v[0-9]+\.[0-9]+\.[0-9]+$'
check 'it passes the organisation runner variable with ubuntu-latest fallback' \
  contains "$WORKFLOW" "runner: \\$\\{\\{ vars\\.CI_RUNNER \\|\\| 'ubuntu-latest' \\}\\}"

printf '%s passed, %s failed\n' "$pass" "$fail"
[ "$fail" -eq 0 ]
