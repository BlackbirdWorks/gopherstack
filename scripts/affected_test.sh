#!/usr/bin/env bash
# Selection logic of scripts/affected.sh against a synthetic module (independent of the real diff).
set -uo pipefail
script="$(git rev-parse --show-toplevel)/scripts/affected.sh"
w=$(mktemp -d)
trap 'rm -rf "$w"' EXIT
cd "$w" || exit 1
git init -q .
printf 'module ex.test/m\n\ngo 1.22\n' >go.mod
mk() { mkdir -p "$1"; printf 'package %s\n' "$(basename "$1")" >"$1/$(basename "$1").go"; }
mk a
mk b
mk c
mk d
mkdir -p t; printf "package t\n" >t/t_test.go
mk examples/x
mkdir -p nested/sub e/testdata
printf 'module ex.test/nested\n\ngo 1.22\n' >nested/go.mod
printf 'package sub\n' >nested/sub/s.go
printf 'package b\n\nimport _ "ex.test/m/a"\n' >b/b.go
printf 'package c_test\n\nimport (\n\t"testing"\n\n\t_ "ex.test/m/a"\n)\n\nfunc TestX(t *testing.T) {}\n' >c/c_test.go
mk e
printf 'x' >e/testdata/f.txt
git add -A && git -c user.email=t@t -c user.name=t commit -qm init

fail=0
check() {
  local desc="$1" want="$2"
  shift 2
  local got
  got=$(bash "$script" "$@" 2>&1 | tr '\n' ' ' | sed 's/ $//')
  if [[ "$got" != "$want" ]]; then
    echo "FAIL: $desc: got [$got] want [$want]"
    fail=1
  fi
}

check "direct leaf" "./a" --direct --files a/a.go
check "build leaf" "./a ./b" --build --files a/a.go
check "build skips test-only pkg" "./a" --build --files a/a_test.go
check "test leaf" "./a ./b ./c" --test --files a/a.go
check "test-only change does not propagate" "./a" --test --files a/a_test.go
check "default mode is test" "./a ./b ./c" --files a/a.go
check "unrelated" "./d" --test --files d/d.go
check "go.mod selects all" "./a ./b ./c ./d ./e ./t" --direct --files go.mod
check "Taskfile selects all" "./a ./b ./c ./d ./e" --build --files Taskfile.yml
check "deleted package dir" "" --test --files gone/gone.go
check "deleted file in live pkg" "./d" --direct --files d/old.go
check "non-go file selects pkg" "./e" --direct --files e/testdata/f.txt
check "md ignored" "" --test --files a/README.md
check "examples excluded" "" --test --files examples/x/x.go
check "nested module excluded" "" --test --files nested/sub/s.go
check "nothing changed" "" --test --files ""
out=$(AFFECTED_FILES=$'a/a.go\nd/d.go' bash "$script" --build | tr '\n' ' ')
[[ "$out" == "./a ./b ./d " ]] || { echo "FAIL: env list: [$out]"; fail=1; }

[[ $fail -eq 0 ]] && echo PASS
exit $fail
