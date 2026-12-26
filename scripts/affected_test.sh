#!/usr/bin/env bash
# Selection logic of scripts/affected.sh against a synthetic module (independent of the real diff).
set -uo pipefail
script="${AFFECTED_SCRIPT:-$(git rev-parse --show-toplevel)/scripts/affected.sh}"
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
mk examples/y
printf 'package y\n\nimport _ "ex.test/m/a"\n' >examples/y/y.go
mkdir -p examples/n/sub
printf 'module ex.test/n\n\ngo 1.22\n' >examples/n/go.mod
printf 'package sub\n' >examples/n/sub/s.go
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
check "examples not reverse deps by default" "./a ./b ./c" --test --files a/a.go
check "include-examples direct" "./examples/x" --include-examples --direct --files examples/x/x.go
check "include-examples reverse dep" "./a ./b ./c ./examples/y" --include-examples --test --files a/a.go
check "include-examples go.mod" "./a ./b ./c ./d ./e ./examples/x ./examples/y ./t" --include-examples --direct --files go.mod
check "include-examples nested module excluded" "" --include-examples --test --files examples/n/sub/s.go
check "nested module excluded" "" --test --files nested/sub/s.go
check "nothing changed" "" --test --files ""
out=$(AFFECTED_FILES=$'a/a.go\nd/d.go' bash "$script" --build | tr '\n' ' ')
[[ "$out" == "./a ./b ./d " ]] || { echo "FAIL: env list: [$out]"; fail=1; }

check_fails() {
  local desc="$1" want_re="$2"
  shift 2
  local out rc
  out=$(bash "$script" "$@" 2>&1)
  rc=$?
  if [[ $rc -eq 0 || ! "$out" =~ $want_re ]]; then
    echo "FAIL: $desc: rc=$rc out=[$out]"
    fail=1
  fi
}

check_fails "unresolved base fails" "does not resolve" --test --base no-such-ref
check_fails "missing origin/main fails" "does not resolve" --test
check "files bypass base check" "./a" --direct --files a/a.go

mkdir -p e/testdata/svc g h
printf '# fixture\n' >e/testdata/svc/PARITY.md
printf 'package svc\n' >e/testdata/svc/handler.go
printf 'package g\n' >g/g.go
printf 'package h\n\nimport _ "ex.test/m/g"\n' >h/h.go
printf '# guards\n' >README.md
mkdir -p ea/child/testdata
printf 'package ea\n\nimport _ "embed"\n\n//go:embed child/testdata/value.txt\nvar V string\n' >ea/ea.go
printf 'package child\n' >ea/child/child.go
printf 'v' >ea/child/testdata/value.txt
mk test/guards
git add -A && git -c user.email=t@t -c user.name=t commit -qm more

check "testdata md selects owner" "./e" --direct --files e/testdata/svc/PARITY.md
check "testdata go selects owner" "./e" --direct --files e/testdata/svc/handler.go
check "testdata embedded by parent selects both" "./ea ./ea/child" --direct --files ea/child/testdata/value.txt
check "root md selects guards" "./test/guards" --direct --files README.md
git tag base0 HEAD
printf 'package d\n\nvar X = 1\n' >d/d.go
git -c user.email=t@t -c user.name=t commit -qam bump
check "explicit base picks branch changes" "./d" --direct --base base0
rm -rf g
check "deleted imported pkg selects importer" "./h" --direct --files g/g.go
check "deleted unimported pkg selects nothing" "" --direct --files zz/zz.go

[[ $fail -eq 0 ]] && echo PASS
exit $fail
