#!/usr/bin/env bash
# ci-desktop-affected.sh — print `true` when the desktop module build can be affected by the change, else `false`.
#
# Relevant: anything under desktop/, root go.mod/go.sum, the CI workflow, this script, or any non-test source/embed
# file in a root-module package that desktop imports (computed with go list for linux + both windows targets).
# Fails open: anything undeterminable prints `true`.
# Changed files: CI_CHANGED_FILES (newline list, for tests) else HEAD^1..HEAD of the PR merge commit.
set -uo pipefail
cd "$(git rev-parse --show-toplevel)"

yes() { echo "true: $*" >&2; echo true; exit 0; }

if [[ -n "${CI_CHANGED_FILES+x}" ]]; then
  files="$CI_CHANGED_FILES"
else
  [[ "${GITHUB_EVENT_NAME:-pull_request}" == pull_request ]] || yes "not a pull_request event"
  git rev-parse -q --verify HEAD^2 >/dev/null 2>&1 || yes "HEAD is not a PR merge commit"
  files=$(git diff --no-renames --name-only HEAD^1 HEAD) || yes "git diff failed"
fi
[[ -n "$files" ]] || { echo "false: no changed files" >&2; echo false; exit 0; }

while IFS= read -r f; do
  case "$f" in
    desktop/* | go.mod | go.sum | .github/workflows/ci.yml | scripts/ci-desktop-affected.sh) yes "$f" ;;
  esac
done <<<"$files"

root=$(go list -m) || yes "go list -m failed"
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
: >"$tmp/list"
fmt='{{if .Module}}{{if eq .Module.Path "'"$root"'"}}{{.Dir}}|{{join .GoFiles ","}},{{join .CgoFiles ","}},{{join .CFiles ","}},{{join .SFiles ","}},{{join .HFiles ","}},{{join .SysoFiles ","}},{{join .EmbedFiles ","}}{{end}}{{end}}'
for target in "1 linux amd64" "0 windows amd64" "0 windows arm64"; do
  read -r cgo goos goarch <<<"$target"
  (cd desktop && CGO_ENABLED=$cgo GOOS=$goos GOARCH=$goarch go list -deps -tags production -f "$fmt" .) >>"$tmp/list" 2>"$tmp/err" \
    || yes "go list failed for $goos/$goarch: $(head -c 300 "$tmp/err")"
done

top=$PWD
while IFS= read -r f; do
  d=$(dirname "$f")
  md=0
  case "$f" in *_test.go | */testdata/*) continue ;; *.md) md=1 ;; esac
  if awk -F'|' -v top="$top" -v d="$d" -v f="$f" -v md="$md" '
    $1 == "" { next }
    { dir = $1; sub("^" top "/?", "", dir); if (dir == "") dir = "."
      if (!md && dir == d) { found = 1; exit }
      n = split($2, a, ",")
      for (i = 1; i <= n; i++) if (a[i] != "" && (dir == "." ? a[i] : dir "/" a[i]) == f) { found = 1; exit } }
    END { exit !found }' "$tmp/list"; then
    yes "$f is in the desktop dependency closure"
  fi
done <<<"$files"

echo "false: no changed file is in the desktop dependency closure" >&2
echo false
