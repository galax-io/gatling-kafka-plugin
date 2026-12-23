#!/usr/bin/env bash
#
# check-commit-msg_test.sh — tests for check-commit-msg.sh.
#
# The script refuses a commit whose subject is not a Conventional Commit, on the author's machine
# (galax-io/galaxio-sdlc-backlog#53). Each case is a real `git commit` in a repository of its own whose hook
# runs the script, so what git itself does with a message (comments, merges, -m) is part of the test. Hermetic: no git
# config of the host, no network.

set -uo pipefail

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT
export GIT_CONFIG_GLOBAL=/dev/null GIT_CONFIG_NOSYSTEM=1 GIT_AUTHOR_NAME=t GIT_AUTHOR_EMAIL=t@t GIT_COMMITTER_NAME=t GIT_COMMITTER_EMAIL=t@t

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

repo="$tmp/repo"
git init -q -b main "$repo"
git -C "$repo" commit -q --allow-empty -m base
mkdir "$repo/.githooks"
printf '#!/usr/bin/env bash\nexec bash "%s/check-commit-msg.sh" "$@"\n' "$here" >"$repo/.githooks/commit-msg"
chmod +x "$repo/.githooks/commit-msg"
git -C "$repo" config core.hooksPath .githooks

commit() { git -C "$repo" commit --allow-empty "$@" 2>&1; }
accepts() {
  local out
  if out="$(commit -m "$1")"; then ok "accepts: $1"; else bad "accepts: $1" "$out"; fi
}
refuses() {
  local out
  if out="$(commit -m "$1")"; then bad "refuses: $1" "$out"; else ok "refuses: $1"; fi
}

echo "a Conventional Commit subject is accepted"
for type in build chore ci docs feat fix perf refactor revert style test; do accepts "$type: a change"; done
accepts "feat(release): a scope"
accepts "chore(deps): update sbt from 1.13.1 to 1.13.2"
accepts "feat!: a breaking change"
accepts "feat(api)!: a breaking change in a scope"
accepts $'fix: a subject\n\nand any body\n\nRefs: BCKLG-53'

echo "any other subject is refused"
refuses "Update gatling-sbt to 4.22.0"
refuses "feature: not a type"
refuses "Feat: a capital"
refuses "feat:no space"
refuses "feat: "
refuses "feat (scope): a space before the scope"
refuses "feat(): an empty scope"
refuses "Merged the two parsers"
refuses $'no type\n\nfeat: a later line does not count'
refuses 'Revert "feat: a change"'

echo "git's own subjects pass"
accepts "fixup! feat: a change"
accepts "squash! feat: a change"
accepts "amend! feat: a change"
git -C "$repo" switch -q -c side
commit -m "feat: on the side" >/dev/null
git -C "$repo" switch -q main
if out="$(git -C "$repo" merge --no-ff --no-edit side 2>&1)"; then ok "accepts: git merge"; else bad "accepts: git merge" "$out"; fi

echo "what git strips is not the subject"
printf '\n# a comment\nfeat: after a comment\n' >"$tmp/msg"
if out="$(commit --cleanup=strip -F "$tmp/msg")"; then ok "accepts a subject under comments"; else bad "accepts a subject under comments" "$out"; fi

echo "the refusal names the subject and the form"
out="$(commit -m "Update sbt")"
for want in "Update sbt" "<type>(<scope>): <description>" "feat" "test"; do
  if grep -qF -- "$want" <<<"$out"; then ok "the message holds: $want"; else bad "the message holds: $want" "$out"; fi
done

echo
echo "check-commit-msg: $pass passed, $fail failed"
[ "$fail" -eq 0 ]
