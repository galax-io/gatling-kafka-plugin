#!/usr/bin/env bash
#
# check-rules.sh — the rules files of this repository have the form every repository shares.
#
# A harness reads them by itself in every call: Codex and agy read AGENTS.md, Claude Code reads
# CLAUDE.md, which brings AGENTS.md in. So AGENTS.md is there, speaks of this repository only, names how
# it is checked, and is short enough to be read whole: agy cuts a longer one and loses its end.
#
#   MISSING   a file, a section of it, or the commands that check the repository
#   LINT      a linter among the commands: linters and formatters run in the pre-commit hook and in CI
#   PROCESS   a section of the organization's process: it lives in galaxio-sdlc-backlog, not here
#   TOO LONG  AGENTS.md is over the limit
#
# Run from anywhere in the repository. It changes nothing.
#
# Exit: 0 the files have the form | 1 they do not.

set -uo pipefail

cd "$(git rev-parse --show-toplevel 2>/dev/null || pwd)" || exit 1
LIMIT=24000
CONSTITUTION=.specify/memory/constitution.md

problems=0
report() {
  printf '%s\n' "$1"
  problems=$((problems + 1))
}
sections() { # file, headings... — each heading is in the file
  local file="$1" section
  shift
  for section in "$@"; do
    grep -qxF -- "## $section" "$file" || report "MISSING $file: ## $section"
  done
}

if [ -f AGENTS.md ]; then
  sections AGENTS.md Role Stack Commands Structure "Test Model" Boundaries
  # The lines scripts/release-phase.sh takes its checks from.
  grep -qE '^# (test|release-check)[[:space:]]+[^[:space:]]' AGENTS.md ||
    report "MISSING AGENTS.md: a '# test' or '# release-check' line under ## Commands"
  grep -qE '^# lint[[:space:]]' AGENTS.md &&
    report "LINT AGENTS.md: a '# lint' line; linters run in lefthook.yml and in CI"
  for section in Milestones "Feature milestones" Labels "Task number" "Commits & PRs" "Agents & Models" "Release Process"; do
    grep -qE -- "^## $section( \(.*\))?\$" AGENTS.md && report "PROCESS AGENTS.md: ## $section"
  done
  size="$(wc -c <AGENTS.md | tr -d ' ')"
  [ "$size" -le "$LIMIT" ] || report "TOO LONG AGENTS.md: $size bytes, the limit is $LIMIT"
else
  report "MISSING AGENTS.md"
fi

if [ ! -f CLAUDE.md ]; then
  report "MISSING CLAUDE.md"
elif ! grep -qxF '@AGENTS.md' CLAUDE.md; then
  report "MISSING CLAUDE.md: the line @AGENTS.md"
fi

if [ -f "$CONSTITUTION" ]; then
  sections "$CONSTITUTION" "Core Principles" Governance
else
  report "MISSING $CONSTITUTION"
fi

if [ "$problems" -gt 0 ]; then
  echo "check-rules: $problems problem(s) in the rules files; the form is the template's, spec-kit-galaxio-bootstrap" >&2
  exit 1
fi
echo "check-rules: the rules files have the form"
