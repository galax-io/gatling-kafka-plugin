#!/usr/bin/env bash
# check-commit-msg.sh <message file> — refuses a subject that is not a Conventional Commit
# (https://www.conventionalcommits.org): the changelog, the release notes and the release build read the type
# from it. The subjects git writes itself for a merge and for fixup/squash/amend pass. The commit-msg job of
# lefthook.yml runs it on the author's machine.
set -euo pipefail

types='build|chore|ci|docs|feat|fix|perf|refactor|revert|style|test'
comment="$(git config core.commentChar || true)"
case "$comment" in '' | auto) comment='#' ;; esac

# The subject is the first line that is neither blank nor a comment.
subject=''
while IFS= read -r line || [ -n "$line" ]; do
  line="${line%$'\r'}"
  [[ "$line" =~ ^[[:space:]]*$ || "$line" == "$comment"* ]] && continue
  subject="$line"
  break
done <"$1"

conventional="^($types)(\([^()]+\))?!?: [^[:space:]]"
gits_own='^(Merge (branch|remote-tracking branch|tag|commit|pull request) |(fixup|squash|amend)! )'
[[ "$subject" =~ $conventional || "$subject" =~ $gits_own ]] && exit 0

cat >&2 <<EOF
commit-msg: the subject is not a Conventional Commit:
  $subject
Write it as  <type>(<scope>): <description>  — the scope is optional, "!" before ":" marks a breaking change.
Types: ${types//|/, }
Example: fix(release): read the tag of the release branch
EOF
exit 1
