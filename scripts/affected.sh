#!/usr/bin/env bash
# affected.sh — print the Go packages affected by the current change.
#
# Changed files = branch vs merge-base(origin/main) + staged + unstaged + untracked.
# Modes:
#   --test   (default) changed pkgs + reverse deps, including via test imports
#   --build  changed pkgs + reverse deps via normal imports
#   --direct changed pkgs only
#   --include-examples  also select root-module packages under examples/ (nested example modules stay excluded)
# Options:
#   --base REF        diff against REF instead of origin/main
#   --files F...      use these files (rest of argv, or AFFECTED_FILES newline list) instead of git
# An unresolvable base (or missing origin/main) fails with exit 2 unless files are given.
# Any change to go.mod/go.sum/go.work/Taskfile.yml/.golangci.yml selects every package.
# Output: sorted `./dir` lines, empty when nothing is affected. Examples and nested modules are excluded.

set -euo pipefail

cd "$(git rev-parse --show-toplevel)"

mode="test"
include_examples=0
base_ref="${LINT_BASE:-}"
files_given=0
changed=()

while [[ $# -gt 0 ]]; do
  case "$1" in
    --direct | --build | --test)
      mode="${1#--}"
      shift
      ;;
    --include-examples)
      include_examples=1
      shift
      ;;
    --base)
      base_ref="$2"
      shift 2
      ;;
    --files)
      files_given=1
      shift
      changed=("$@")
      break
      ;;
    *)
      echo "affected: unknown argument $1" >&2
      exit 2
      ;;
  esac
done

if [[ $files_given -eq 0 && -n "${AFFECTED_FILES:-}" ]]; then
  files_given=1
  mapfile -t changed <<<"$AFFECTED_FILES"
fi

if [[ $files_given -eq 0 ]]; then
  [[ -n "$base_ref" ]] || base_ref=origin/main
  if ! git rev-parse --verify -q "$base_ref^{commit}" >/dev/null 2>&1; then
    echo "affected: base ref '$base_ref' does not resolve; fetch it or pass --base REF / --files" >&2
    exit 2
  fi
  if ! merge_base=$(git merge-base HEAD "$base_ref" 2>/dev/null); then
    echo "affected: no merge base between HEAD and '$base_ref'" >&2
    exit 2
  fi
  mapfile -t changed < <(
    {
      git diff --no-renames --name-only "$merge_base"
      git diff --no-renames --name-only HEAD
      git ls-files --others --exclude-standard
    } | LC_ALL=C sort -u
  )
fi

tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT

printf '%s\n' "${changed[@]}" | sed '/^$/d' >"$tmp/changed"
[[ -s "$tmp/changed" ]] || exit 0

git ls-files --cached --others --exclude-standard -- '*/go.mod' | xargs -r -n1 dirname >"$tmp/nested"

go list -e -f '{{.ImportPath}}|{{.Dir}}|{{len .GoFiles}},{{len .TestGoFiles}},{{len .XTestGoFiles}}|{{join .Imports " "}}|{{join .TestImports " "}} {{join .XTestImports " "}}|{{join .EmbedFiles " "}}' ./... >"$tmp/pkgs"

LC_ALL=C awk -v mode="$mode" -v incex="$include_examples" -v root="$PWD" -v modpath="$(go list -m)" -f /dev/fd/3 "$tmp/changed" "$tmp/nested" "$tmp/pkgs" 3<<'AWK' | LC_ALL=C sort -u
function walk_up(dir,   d) {
  d = dir
  while (1) {
    if (d in pkgdir) return d
    if (d in nested || d == ".") return ""
    if (d !~ /\//) return ""
    sub(/\/[^\/]*$/, "", d)
  }
}
function in_nested(dir,   d) {
  d = dir
  while (d != "." && d != "") {
    if (d in nested) return 1
    if (d !~ /\//) break
    sub(/\/[^\/]*$/, "", d)
  }
  return d in nested
}
function mark(d, propagate) {
  if (d == "") return
  direct[d] = 1
  if (propagate) prop[d] = 1
}
FILENAME == ARGV[1] { chg[++nchg] = $0; next }
FILENAME == ARGV[2] { nested[$0] = 1; next }
{
  n = split($0, a, "|")
  if (a[3] == "0,0,0") next
  d = a[2]
  if (d == root) d = "."
  else if (index(d, root "/") == 1) d = substr(d, length(root) + 2)
  else next
  if (!incex && d ~ /^examples(\/|$)/) next
  ip[a[1]] = d
  if (a[3] !~ /^0,/) hasgo[d] = 1
  pkgdir[d] = 1
  imps[d] = a[4]
  timps[d] = a[5]
  allimps[d] = a[4] " " a[5]
  nemb = split(a[6], e, " ")
  for (i = 1; i <= nemb; i++) emb[(d == "." ? "" : d "/") e[i]] = d
}
END {
  all = 0
  for (i = 1; i <= nchg; i++) {
    f = chg[i]
    if (f ~ /(^|\/)(go\.mod|go\.sum|go\.work|go\.work\.sum)$/ && f !~ /\//) all = 1
    if (f == "Taskfile.yml" || f == ".golangci.yml") all = 1
  }
  if (all) {
    for (d in pkgdir) if (mode != "build" || d in hasgo) print (d == "." ? "." : "./" d)
    exit
  }
  for (i = 1; i <= nchg; i++) {
    f = chg[i]
    dir = f
    if (dir !~ /\//) dir = "."; else sub(/\/[^\/]*$/, "", dir)
    if (f ~ /(^|\/)testdata\//) {
      td = f
      sub(/\/?testdata\/.*$/, "", td)
      mark(walk_up(td == "" ? "." : td), 1)
      if (f in emb) mark(emb[f], 1)
      continue
    }
    if (f ~ /\.md$/) {
      if (f !~ /\// || f ~ /^(docs|services)\//) mark(("test/guards" in pkgdir) ? "test/guards" : "", 0)
      if (f ~ /^services\//) mark(walk_up(dir), 0)
      continue
    }
    if (f in emb) { mark(emb[f], 1); continue }
    if (f ~ /\.go$/) {
      if (dir in pkgdir) mark(dir, f !~ /_test\.go$/)
      else if (dir != "." && !in_nested(dir) && (incex || dir !~ /^examples(\/|$)/)) gone[dir] = 1
      continue
    }
    mark(walk_up(dir), 1)
  }
  for (g in gone) {
    gp = modpath "/" g
    for (d in pkgdir) {
      n = split(allimps[d], im, " ")
      for (j = 1; j <= n; j++) if (im[j] == gp) mark(d, 1)
    }
  }
  for (d in pkgdir) {
    n = split(imps[d], im, " ")
    for (j = 1; j <= n; j++) if (im[j] in ip) rdep[ip[im[j]]] = rdep[ip[im[j]]] " " d
    n = split(timps[d], im, " ")
    for (j = 1; j <= n; j++) if (im[j] in ip) trdep[ip[im[j]]] = trdep[ip[im[j]]] " " d
  }
  nq = 0
  for (d in prop) { out[d] = 1; queue[++nq] = d; seen[d] = 1 }
  for (qi = 1; qi <= nq; qi++) {
    n = split(rdep[queue[qi]], r, " ")
    for (j = 1; j <= n; j++) if (!(r[j] in seen)) { seen[r[j]] = 1; out[r[j]] = 1; queue[++nq] = r[j] }
  }
  if (mode == "test") {
    for (qi = 1; qi <= nq; qi++) {
      n = split(trdep[queue[qi]], r, " ")
      for (j = 1; j <= n; j++) out[r[j]] = 1
    }
  }
  if (mode == "direct") { delete out }
  for (d in direct) out[d] = 1
  for (d in out) if (mode != "build" || d in hasgo) print (d == "." ? "." : "./" d)
}
AWK
