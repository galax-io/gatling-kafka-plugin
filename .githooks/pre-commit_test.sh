#!/usr/bin/env bash
#
# pre-commit_test.sh — tests for what pre-commit does with an unformatted file of a commit.
#
# Hermetic: a repository in a temp directory, and stubs of shfmt and sbt. The shfmt stub's rule is "no two spaces in a
# row"; the sbt stub's rule is the same for .scala and .sbt files of its directory, and it logs each call to $SBT_LOG.
# The hook runs as git runs it, through `git commit` with core.hooksPath.

set -uo pipefail

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT

pass=0
fail=0
check() {
  if [ "$2" = "$3" ]; then
    printf '  ✓ %s\n' "$1"
    pass=$((pass + 1))
  else
    printf '  ✗ %s\n     expected [%s], got [%s]\n' "$1" "$3" "$2"
    fail=$((fail + 1))
  fi
}

mkdir -p "$tmp/bin" "$tmp/repo/.githooks" "$tmp/repo/sub"
# shfmt -i 2 -ci [-w] <file>: prints the formatted file, or writes it; a file that says SYNTAX cannot be parsed
cat >"$tmp/bin/shfmt" <<'STUB'
#!/usr/bin/env bash
file="${!#}"
grep -q SYNTAX "$file" && exit 2
out="$(sed 's/  */ /g' "$file")"
case " $* " in *' -w '*) printf '%s\n' "$out" >"$file" ;; *) printf '%s\n' "$out" ;; esac
STUB
# sbt -batch <command>...: logs the directory and the commands to $SBT_LOG. scalafmtOnly <files> squeezes the spaces
# of those files. scalafmtCheckAll and scalafmtSbtCheck fail when a .scala or .sbt file of the directory has two spaces
# in a row; a nested build (a directory with its own build.sbt, one level down here) keeps its own files.
# javafmtCheckAll fails the same way for the .java files under src/main/java and src/test/java. javafmt and
# Test/javafmt format the ones of their directory that the `set ... includeFilter` before them names, and fail on one
# that says SYNTAX.
cat >"$tmp/bin/sbt" <<'STUB'
#!/usr/bin/env bash
# As sbt 2 without --server: its thin client reads several commands as one, and fails.
server=0
args=()
for a in "$@"; do
  case "$a" in
    --server) server=1 ;;
    *) args+=("$a") ;;
  esac
done
set -- ${args[@]+"${args[@]}"}
if [ "$server" = 0 ] && [ "$1" = -batch ] && [ "$#" -gt 2 ]; then exit 1; fi
shift
echo "$PWD: $*" >>"$SBT_LOG"
rc=0
only=""
for c in "$@"; do
  case "$c" in
    set\ *javafmt\ /\ includeFilter*) only="$(printf '%s' "$c" | grep -oE '"[^"]*"' | tr -d '"')" ;;
    javafmt|Test/javafmt)
      dir=src/main/java
      [ "$c" = javafmt ] || dir=src/test/java
      while IFS= read -r f; do
        case "$f" in "$PWD/$dir/"*) ;; *) continue ;; esac
        grep -q SYNTAX "$f" && exit 1
        out="$(sed 's/  */ /g' "$f")"
        printf '%s\n' "$out" >"$f"
      done <<<"$only" ;;
    javafmtCheckAll)
      for f in $(git ls-files -- 'src/*.java'); do
        grep -q '  ' "$f" && rc=1
      done ;;
    scalafmtOnly\ *)
      for f in ${c#scalafmtOnly }; do
        out="$(sed 's/  */ /g' "$f")"
        printf '%s\n' "$out" >"$f"
      done ;;
    scalafmtCheckAll|scalafmtSbtCheck)
      for f in $(git ls-files -- '*.scala' '*.sbt'); do
        [ -f "${f%%/*}/build.sbt" ] && [ "${f%%/*}" != "$f" ] && continue
        grep -q '  ' "$f" && rc=1
      done ;;
  esac
done
exit $rc
STUB
# mvn -q -B spotless:check, run in the Java example: fails while a .java file under src has two spaces in a row.
# mvn -q -B spotless:apply -DspotlessFiles=<regex>,...: formats the files whose absolute path matches one of them,
# and fails on one that says SYNTAX.
cat >"$tmp/bin/mvn" <<'STUB'
#!/usr/bin/env bash
echo "mvn $*" >>"$SBT_LOG"
case "$*" in
  *spotless:check) ! grep -rq '  ' src ;;
  *spotless:apply\ -DspotlessFiles=*)
    args="$*"
    patterns="${args##*-DspotlessFiles=}"
    for f in $(find "$PWD/src" -type f); do
      printf '%s\n' "$f" | grep -qE "$(printf '%s' "$patterns" | tr , '|')" || continue
      grep -q SYNTAX "$f" && exit 1
      out="$(sed 's/  */ /g' "$f")"
      printf '%s\n' "$out" >"$f"
    done ;;
  *) exit 1 ;;
esac
STUB
# gradlew -q spotlessCheck: the same rule for the Kotlin example's sources and build scripts.
# gradlew -q spotlessApply -PspotlessIdeHook=<path>,...: formats exactly the named files.
mkdir -p "$tmp/repo/examples/java/src" "$tmp/repo/examples/kotlin/src"
cat >"$tmp/repo/examples/kotlin/gradlew" <<'STUB'
#!/usr/bin/env bash
echo "gradlew $*" >>"$SBT_LOG"
case "$*" in
  *spotlessCheck) ! grep -rq '  ' src *.kts ;;
  *spotlessApply\ -PspotlessIdeHook=*)
    args="$*"
    paths="${args##*-PspotlessIdeHook=}"
    for f in $(printf '%s' "$paths" | tr , ' '); do
      grep -q SYNTAX "$f" && exit 1
      out="$(sed 's/  */ /g' "$f")"
      printf '%s\n' "$out" >"$f"
    done ;;
  *) exit 1 ;;
esac
STUB
printf '<project/>\n' >"$tmp/repo/examples/java/pom.xml"
printf 'plugins {}\n' >"$tmp/repo/examples/kotlin/build.gradle.kts"
printf 'class Kept {}\n' >"$tmp/repo/examples/java/src/Kept.java"
printf 'val kept = 1\n' >"$tmp/repo/examples/kotlin/src/Kept.kt"
chmod +x "$tmp/bin/shfmt" "$tmp/bin/sbt" "$tmp/bin/mvn" "$tmp/repo/examples/kotlin/gradlew"
cp "$here/pre-commit" "$here/format-check" "$tmp/repo/.githooks/"
chmod +x "$tmp/repo/.githooks/"*
export PATH="$tmp/bin:$PATH" GIT_CONFIG_GLOBAL=/dev/null GIT_CONFIG_SYSTEM=/dev/null SBT_LOG="$tmp/sbt.log"
cd "$tmp/repo" || exit 1
git init -q
git config user.email t@t
git config user.name t
printf 'one two\n' >kept.sh
printf 'one two\n' >kept.scala
printf 'name := "x"\n' >build.sbt
printf 'maxColumn = 100\n' >.scalafmt.conf
printf 'name := "sub"\n' >sub/build.sbt
cp .scalafmt.conf sub/.scalafmt.conf
git add -A
git commit -qm base
git config core.hooksPath .githooks

commit() { # <git commit args...> -> exit code in $rc, output in $tmp/out
  rc=0
  git commit -qm c "$@" >"$tmp/out" 2>&1 || rc=$?
}
reset() {
  git reset -q --hard
  git clean -fdq -e .githooks
}
tracked_changes() { git status --short --untracked-files=no | tr -d '\n'; }

echo "pre-commit:"

printf 'a   b\n' >bad.sh
printf 'c   d\n' >'bad one.sh'
git add bad.sh 'bad one.sh'
commit
check "unformatted shell: committed" "$rc" 0
check "unformatted shell: formatted in the commit" "$(git show HEAD:bad.sh 2>/dev/null)" 'a b'
check "unformatted shell, a space in its name: formatted in the commit" "$(git show 'HEAD:bad one.sh' 2>/dev/null)" 'c d'
check "unformatted shell: the working copy is the commit" "$(tracked_changes)" ""
check "unformatted shell: said" "$(grep -c 'bad.sh' "$tmp/out")" 1
reset

printf 'x y\n' >good.sh
git add good.sh
commit
check "formatted shell: committed" "$rc" 0
check "formatted shell: nothing said" "$(cat "$tmp/out")" ""
reset

printf 'p   q\n' >part.sh
git add part.sh
printf 'p   q\nnot staged\n' >part.sh
commit
check "unformatted shell staged in part: refused" "$rc" 1
check "unformatted shell staged in part: named" "$(grep -c '  part.sh' "$tmp/out")" 1
check "unformatted shell staged in part: the index is untouched" "$(git show :part.sh)" 'p   q'
check "unformatted shell staged in part: the working copy is untouched" "$(cat part.sh)" "$(printf 'p   q\nnot staged')"
reset

printf 'p q\n' >part-good.sh
git add part-good.sh
printf 'p q\nnot   staged\n' >part-good.sh
commit
check "formatted shell staged in part: committed as staged" "$rc:$(git show HEAD:part-good.sh 2>/dev/null)" '0:p q'
reset

printf 'a   b\n' >bad.scala
git add bad.scala
commit
check "unformatted scala: committed" "$rc" 0
check "unformatted scala: formatted in the commit" "$(git show HEAD:bad.scala 2>/dev/null)" 'a b'
check "unformatted scala: the working copy is the commit" "$(tracked_changes)" ""
check "unformatted scala: sbt gets an absolute path to scalafmtOnly" "$(grep -c 'scalafmtOnly /.*bad.scala$' "$SBT_LOG")" 1
check "unformatted scala: scalafmtAll is never run" "$(grep -c 'scalafmtAll' "$SBT_LOG")" 0
reset

printf 'name   := "y"\n' >build.sbt
git add build.sbt
commit
check "unformatted sbt build file: formatted in the commit" "$rc:$(git show HEAD:build.sbt 2>/dev/null)" '0:name := "y"'
reset

printf 'a   b\n' >bad.scala
printf 'n   m\n' >sub/Nested.scala
git add bad.scala sub/Nested.scala
commit
check "nested build: committed" "$rc" 0
check "nested build: the root build does not get the nested file" "$(grep -c 'repo: scalafmtOnly.*Nested' "$SBT_LOG")" 0
check "nested build: its own build formats it" "$(grep -c 'repo/sub: scalafmtOnly /.*sub/Nested.scala$' "$SBT_LOG")" 1
check "nested build: formatted in the commit" "$(git show HEAD:sub/Nested.scala 2>/dev/null)" 'n m'
reset

printf 'p   q\n' >part.scala
git add part.scala
printf 'p   q\nnot staged\n' >part.scala
commit
check "unformatted scala staged in part: refused" "$rc" 1
check "unformatted scala staged in part: named" "$(grep -c 'part.scala' "$tmp/out")" 1
check "unformatted scala staged in part: the index is untouched" "$(git show :part.scala)" 'p   q'
check "unformatted scala staged in part: the working copy is untouched" "$(cat part.scala)" "$(printf 'p   q\nnot staged')"
reset

printf 'x y\n' >good.scala
git add good.scala
commit
check "formatted scala: committed" "$rc" 0
check "formatted scala: nothing said" "$(cat "$tmp/out")" ""
reset

printf 'one   three\n' >kept.scala
commit -a
check "commit -a of unformatted scala: formatted in the commit" "$rc:$(git show HEAD:kept.scala)" '0:one three'
check "commit -a of unformatted scala: the index and the working copy are the commit" "$(tracked_changes)" ""
reset

printf 'one   four\n' >kept.scala
commit kept.scala
check "commit <path> of unformatted scala: refused" "$rc" 1
check "commit <path> of unformatted scala: the working copy is untouched" "$(cat kept.scala)" 'one   four'
reset

printf 'one   four\n' >kept.sh
commit kept.sh
check "commit <path> of unformatted shell: refused" "$rc" 1
check "commit <path> of unformatted shell: the working copy is untouched" "$(cat kept.sh)" 'one   four'
reset

printf 'SYNTAX   x\n' >broken.sh
git add broken.sh
commit
check "file the formatter cannot read: refused" "$rc" 1
reset

for f in examples/java/src/Main.java examples/kotlin/src/Main.kt examples/kotlin/build.gradle.kts; do
  n=${f##*/}
  printf 'a   b\n' >"$f"
  git add "$f"
  commit
  check "unformatted $n: committed" "$rc" 0
  check "unformatted $n: formatted in the commit" "$(git show "HEAD:$f" 2>/dev/null)" 'a b'
  check "unformatted $n: the working copy is the commit" "$(tracked_changes)" ""
  reset

  printf 'p   q\n' >"$f"
  git add "$f"
  printf 'p   q\nnot staged\n' >"$f"
  : >"$SBT_LOG"
  commit
  check "unformatted $n staged in part: refused" "$rc" 1
  check "unformatted $n staged in part: the index is untouched" "$(git show ":$f")" 'p   q'
  check "unformatted $n staged in part: the working copy is untouched" "$(cat "$f")" "$(printf 'p   q\nnot staged')"
  check "unformatted $n staged in part: nothing is formatted" "$(grep -c 'Apply\|apply' "$SBT_LOG")" 0
  reset

  printf 'SYNTAX   x\n' >"$f"
  git add "$f"
  commit
  check "$n the formatter cannot read: refused" "$rc" 1
  check "$n the formatter cannot read: the index is untouched" "$(git show ":$f")" 'SYNTAX   x'
  reset

  printf 'c d\n' >"$f"
  git add "$f"
  commit
  check "formatted $n: committed" "$rc" 0
  reset
done

for f in examples/java/src/Kept.java examples/kotlin/src/Kept.kt; do
  printf 'one   five\n' >"$f"
  : >"$SBT_LOG"
  commit "$f"
  check "commit <path> of unformatted ${f##*/}: refused" "$rc" 1
  check "commit <path> of unformatted ${f##*/}: the working copy is untouched" "$(cat "$f")" 'one   five'
  reset
done

for f in src/main/java/Api.java src/test/java/ApiTest.java; do
  n=${f##*/}
  mkdir -p "${f%/*}"
  printf 'a   b\n' >"$f"
  git add "$f"
  : >"$SBT_LOG"
  commit
  check "unformatted $n: committed" "$rc" 0
  check "unformatted $n: formatted in the commit" "$(git show "HEAD:$f" 2>/dev/null)" 'a b'
  check "unformatted $n: the working copy is the commit" "$(tracked_changes)" ""
  check "unformatted $n: javafmtAll, which ignores the filter, is never run" "$(grep -c 'javafmtAll' "$SBT_LOG")" 0
  reset

  mkdir -p "${f%/*}"
  printf 'p   q\n' >"$f"
  git add "$f"
  printf 'p   q\nnot staged\n' >"$f"
  : >"$SBT_LOG"
  commit
  check "unformatted $n staged in part: refused" "$rc" 1
  check "unformatted $n staged in part: the index is untouched" "$(git show ":$f")" 'p   q'
  check "unformatted $n staged in part: the working copy is untouched" "$(cat "$f")" "$(printf 'p   q\nnot staged')"
  check "unformatted $n staged in part: nothing is formatted" "$(grep -c 'includeFilter' "$SBT_LOG")" 0
  reset

  mkdir -p "${f%/*}"
  printf 'SYNTAX   x\n' >"$f"
  git add "$f"
  commit
  check "$n the formatter cannot read: refused" "$rc" 1
  check "$n the formatter cannot read: the index is untouched" "$(git show ":$f")" 'SYNTAX   x'
  reset

  mkdir -p "${f%/*}"
  printf 'c d\n' >"$f"
  git add "$f"
  commit
  check "formatted $n: committed" "$rc" 0
  reset
done

# two files at once, a space in one name: both are formatted, and a file the commit does not name is not
mkdir -p src/main/java
printf 'class   One {}\n' >src/main/java/One.java
printf 'class   Two {}\n' >'src/main/java/Two words.java'
git add src/main/java
commit
check "two Java files, a space in a name: formatted in the commit" \
  "$rc:$(git show HEAD:src/main/java/One.java 2>/dev/null):$(git show 'HEAD:src/main/java/Two words.java' 2>/dev/null)" \
  '0:class One {}:class Two {}'
reset

mkdir -p src/main/java
printf 'class Old {}\n' >src/main/java/Old.java
git add src/main/java/Old.java
git commit -qm old
printf 'class   Old {}\n' >src/main/java/Old.java
commit src/main/java/Old.java
check "commit <path> of unformatted Java: refused" "$rc" 1
check "commit <path> of unformatted Java: the working copy is untouched" "$(cat src/main/java/Old.java)" 'class   Old {}'
reset

mkdir -p tools
printf 'class   Tool {}\n' >tools/Tool.java
git add tools/Tool.java
: >"$SBT_LOG"
commit
check "Java of no build: committed as it is" "$rc:$(git show HEAD:tools/Tool.java 2>/dev/null)" '0:class   Tool {}'
check "Java of no build: no formatter is asked" "$(cat "$SBT_LOG")" ""
reset

printf 'a   b\n' >only.sh
git add only.sh
rc=0
bash .githooks/format-check --all >/dev/null 2>&1 || rc=$?
check "format-check --all, as CI runs it: refuses" "$rc" 1
check "format-check --all, as CI runs it: changes nothing" "$(cat only.sh)" 'a   b'

echo "pre-commit: $pass passed, $fail failed"
[ "$fail" = 0 ]
