#!/usr/bin/env bash
#
# check-rules.sh — the rules files of this repository have the form every repository shares.
#
# A harness reads them by itself in every call: Codex and agy read AGENTS.md, Claude Code reads
# CLAUDE.md, which brings AGENTS.md in. So AGENTS.md is there, speaks of this repository only, and is short
# enough to be read whole: agy cuts a longer one and loses its end. The commands of the repository are in
# .ai-sdlc/verification.yaml; that the file is there is all this looks at.
#
#   MISSING   a file, or a section of it
#   LINT      a section of commands in AGENTS.md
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
VERIFICATION=.ai-sdlc/verification.yaml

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
  sections AGENTS.md Role Stack Structure "Test Model" Boundaries
  grep -qxF -- '## Commands' AGENTS.md &&
    report "LINT AGENTS.md: ## Commands; the commands are in $VERIFICATION"
  for section in Milestones "Feature milestones" Labels "Task number" "Commits & PRs" "Agents & Models" "Release Process"; do
    grep -qE -- "^## $section( \(.*\))?\$" AGENTS.md && report "PROCESS AGENTS.md: ## $section"
  done
  size="$(wc -c <AGENTS.md | tr -d ' ')"
  [ "$size" -le "$LIMIT" ] || report "TOO LONG AGENTS.md: $size bytes, the limit is $LIMIT"
else
  report "MISSING AGENTS.md"
fi

[ -f "$VERIFICATION" ] || report "MISSING $VERIFICATION"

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
