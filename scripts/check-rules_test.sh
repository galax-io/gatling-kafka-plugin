#!/usr/bin/env bash
#
# check-rules_test.sh — tests for scripts/check-rules.sh.
#
# Hermetic: each case builds a small repository and runs the script in it. What is under test is the
# form of the rules files: AGENTS.md speaks of its own repository only, whole and short enough for every
# harness; CLAUDE.md brings it to Claude Code; the constitution has its sections.

set -uo pipefail

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
script="$here/check-rules.sh"
tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT

pass=0
fail=0
ok() {
  printf '  ✓ %s\n' "$1"
  pass=$((pass + 1))
}
bad() {
  printf '  ✗ %s\n     %s\n' "$1" "$2"
  fail=$((fail + 1))
}

new_repo() { # name — a repository whose rules files have the form; sets $d
  d="$tmp/$1"
  mkdir -p "$d/.specify/memory"
  printf '@AGENTS.md\n' >"$d/CLAUDE.md"
  {
    printf '# demo — Agent Guide\n\nWhat it is.\n\n## Role\n\nr\n\n## Stack\n\ns\n\n## Commands\n\n'
    printf '```bash\n# test        go test ./...\n```\n\n'
    printf '## Structure\n\ns\n\n## Test Model\n\nt\n\n## Boundaries\n\nb\n'
  } >"$d/AGENTS.md"
  printf '# demo Constitution\n\n## Core Principles\n\n### I. One\n\np\n\n## Governance\n\ng\n' \
    >"$d/.specify/memory/constitution.md"
}
run() {
  out="$(cd "$d" && bash "$script" 2>&1)"
  rc=$?
}
passes() { # description
  run
  if [ "$rc" = 0 ]; then ok "$1"; else bad "$1" "rc=$rc: $out"; fi
}
fails() { # description, the line it must print
  run
  if [ "$rc" = 1 ] && grep -qxF -- "$2" <<<"$out"; then ok "$1"; else bad "$1" "rc=$rc, wanted '$2': $out"; fi
}

echo "check-rules.sh"

new_repo form
passes "files of the form pass"

new_repo own-sections
printf '\n## Architecture\n\na\n\n## Release\n\nhow it is tagged\n\n## Labels we use\n\nours\n' >>"$d/AGENTS.md"
passes "sections of the repository's own are allowed"

new_repo no-agents
rm "$d/AGENTS.md"
fails "a missing AGENTS.md is found" "MISSING AGENTS.md"

for section in Role Stack Commands Structure "Test Model" Boundaries; do
  new_repo "no-${section// /-}"
  sed "s/^## $section\$/## Other/" "$d/AGENTS.md" >"$d/new" && mv "$d/new" "$d/AGENTS.md"
  fails "a missing section '$section' is found" "MISSING AGENTS.md: ## $section"
done

new_repo no-check
sed '/^# test/d' "$d/AGENTS.md" >"$d/new" && mv "$d/new" "$d/AGENTS.md"
fails "no command that checks the repository is found" "MISSING AGENTS.md: a '# test' or '# release-check' line under ## Commands"
new_repo check-release-check
sed "s/^# test /# release-check /" "$d/AGENTS.md" >"$d/new" && mv "$d/new" "$d/AGENTS.md"
passes "a '# release-check' line is enough"
new_repo lint-line
sed 's/^# test .*/&\n# lint    go vet .\/.../' "$d/AGENTS.md" | awk '{ gsub(/\\n/, "\n"); print }' >"$d/new" && mv "$d/new" "$d/AGENTS.md"
fails "a linter among the commands is found" "LINT AGENTS.md: a '# lint' line; linters run in lefthook.yml and in CI"

new_repo size-limit
printf '%*s' "$((24000 - $(wc -c <"$d/AGENTS.md")))" '' >>"$d/AGENTS.md"
passes "AGENTS.md of 24000 bytes passes"
printf 'x' >>"$d/AGENTS.md"
fails "AGENTS.md over 24000 bytes is found" "TOO LONG AGENTS.md: 24001 bytes, the limit is 24000"

for section in Milestones "Feature milestones" Labels "Task number" "Commits & PRs" "Agents & Models" "Release Process"; do
  new_repo "process-${section// /-}"
  printf '\n## %s (ALWAYS)\n\nthe organization process\n' "$section" >>"$d/AGENTS.md"
  fails "the organization's section '$section' is found" "PROCESS AGENTS.md: ## $section"
done
new_repo process-bare
printf '\n## Commits & PRs\n\nthe organization process\n' >>"$d/AGENTS.md"
fails "it is found without (ALWAYS) too" "PROCESS AGENTS.md: ## Commits & PRs"

new_repo no-claude
rm "$d/CLAUDE.md"
fails "a missing CLAUDE.md is found" "MISSING CLAUDE.md"
new_repo claude-no-import
printf '# Rules of its own\n' >"$d/CLAUDE.md"
fails "a CLAUDE.md that does not bring in AGENTS.md is found" "MISSING CLAUDE.md: the line @AGENTS.md"

new_repo no-constitution
rm "$d/.specify/memory/constitution.md"
fails "a missing constitution is found" "MISSING .specify/memory/constitution.md"
for section in "Core Principles" Governance; do
  new_repo "constitution-${section// /-}"
  sed "s/^## $section\$/## Other/" "$d/.specify/memory/constitution.md" >"$d/new" && mv "$d/new" "$d/.specify/memory/constitution.md"
  fails "a constitution without '$section' is found" "MISSING .specify/memory/constitution.md: ## $section"
done

new_repo all
printf '## Labels (ALWAYS)\n' >"$d/AGENTS.md"
rm "$d/CLAUDE.md"
run
if [ "$rc" = 1 ] && [ "$(grep -cE '^(MISSING|PROCESS) ' <<<"$out")" = 9 ]; then
  ok "every problem is named in one run"
else
  bad "every problem is named in one run" "$out"
fi

new_repo subdir
mkdir -p "$d/a/b" && git -C "$d" init -q
out="$(cd "$d/a/b" && bash "$script" 2>&1)"
rc=$?
if [ "$rc" = 0 ]; then ok "it runs from anywhere in the repository"; else bad "it runs from anywhere in the repository" "rc=$rc: $out"; fi

printf '\n%d passed, %d failed\n' "$pass" "$fail"
[ "$fail" -eq 0 ]
