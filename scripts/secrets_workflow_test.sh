#!/usr/bin/env bash
# secrets_workflow_test.sh — what the secrets workflow promises (BCKLG-1303): every pull request is scanned for
# secrets in its commits, whatever they change, and a run started by hand scans the whole history. A leak fails the
# job and the log shows the rule and the place, never the secret. Hermetic: the step runs as written, with `docker`
# stubbed, so the arguments of gitleaks are what is asserted; no network, no image.
# shellcheck disable=SC2016 # the patterns hold the text of a workflow, `${{ }}` and `$VAR` as written there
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
check 'the organisation runner is used where the repository sets one' contains "$WORKFLOW" "runs-on: \\$\\{\\{ vars\\.CI_RUNNER \\|\\| 'ubuntu-latest' \\}\\}"
check 'the whole history is fetched' contains "$WORKFLOW" '^          fetch-depth: 0$'
check 'the checkout leaves no credentials behind' contains "$WORKFLOW" '^          persist-credentials: false$'
check 'the checkout is pinned by a commit' contains "$WORKFLOW" 'actions/checkout@[0-9a-f]{40} # v'
check 'gitleaks is a container pinned by digest, not a download' contains "$WORKFLOW" '^  GITLEAKS_IMAGE: ghcr\.io/gitleaks/gitleaks@sha256:[0-9a-f]{64} # [0-9]+\.[0-9]+\.[0-9]+$'
check 'no secret of the organisation is given to it' lacks "$WORKFLOW" '\$\{\{ *secrets\.'
check 'no expression of the event is written into a script' bash -c '! awk "/run: \\|/ {on=1; next} /^      - / {on=0} on" "$1" | grep -q "\\$\\{\\{"' _ "$WORKFLOW"

step_of() { # <step name> -> the script of that step, unindented
  awk -v n="- name: $1" 'index($0, n) { on = 1; next } on && /^      - name:/ { exit } on && /run: \|/ { run = 1; next } on && run { sub(/^          /, ""); print }' "$WORKFLOW"
}
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
step_of 'gitleaks' >"$tmp/scan.sh"
check 'the scan step is found in the workflow' test -s "$tmp/scan.sh"

IMAGE='ghcr.io/gitleaks/gitleaks@sha256:0000000000000000000000000000000000000000000000000000000000000000'
scan() { # <event> <docker status> -> the status of the step; what docker was asked is in $tmp/docker.log
  local bin="$tmp/bin"
  rm -rf "$bin" "$tmp/docker.log" "$tmp/out"
  mkdir -p "$bin"
  printf '#!/bin/sh\nprintf "%%s\\n" "$*" >>"%s/docker.log"\nexit %s\n' "$tmp" "$2" >"$bin/docker"
  chmod +x "$bin/docker"
  (cd "$tmp" && env PATH="$bin:$PATH" GITLEAKS_IMAGE="$IMAGE" EVENT_NAME="$1" BASE_SHA=1111111 HEAD_SHA=2222222 \
    bash "$tmp/scan.sh" >"$tmp/out" 2>&1)
}
asked() { grep -qE -e "$1" "$tmp/docker.log"; }
said() { grep -qE -e "$1" "$tmp/out"; }

scan pull_request 0 && rc=0 || rc=$?
check 'a pull request with no leak passes' test "$rc" -eq 0
check 'the scan runs the pinned image' asked "$IMAGE"
check 'a pull request scans the commits it adds: base..head' asked '--log-opts=1111111\.\.2222222'
check 'the match is redacted' asked '--redact'
check 'the log names every finding: the rule and the place, which gitleaks prints only when verbose' asked '--verbose'
check 'the repository is the one checked out' asked '-v .*:/repo'
scan workflow_dispatch 0 && rc=0 || rc=$?
check 'a run by hand passes when the history is clean' test "$rc" -eq 0
check 'a run by hand scans every commit of every ref' asked '--log-opts=--all'
check 'a run by hand has no range' bash -c '! grep -q "1111111" "$1"' _ "$tmp/docker.log"
scan pull_request 2 && rc=0 || rc=$?
check 'a leak fails the job' test "$rc" -ne 0
check 'a leak is said to be a leak' said 'secret'
scan pull_request 1 && rc=0 || rc=$?
check 'a failure of the tool itself fails the job' test "$rc" -ne 0
check 'a failure of the tool is said with its status, not taken for a leak' said 'gitleaks failed with 1'

printf '%s passed, %s failed\n' "$pass" "$fail"
[ "$fail" -eq 0 ]
