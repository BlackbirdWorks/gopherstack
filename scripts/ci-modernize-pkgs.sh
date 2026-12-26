#!/usr/bin/env bash
# ci-modernize-pkgs.sh — print the `go fix` package arguments for CI, one per line.
#
# Pull requests: packages from scripts/affected.sh --test (changed + reverse deps, incl. via tests; a dependency
# can add a `//go:fix inline` directive, so changed-only is not enough). Prints nothing when nothing is affected.
# Prints ./... (whole tree) for non-PR events, a non-merge checkout, workflow/go.mod/lint-config changes, or any
# affected.sh failure. Root-module examples/ packages are included (nested example modules are not part of ./...).
# Changed files: CI_CHANGED_FILES (newline list, for tests) else HEAD^1..HEAD of the PR merge commit.
set -uo pipefail
cd "$(git rev-parse --show-toplevel)" || exit 1

full() { echo "modernize: whole tree: $*" >&2; echo './...'; exit 0; }

if [[ -n "${CI_CHANGED_FILES+x}" ]]; then
  files="$CI_CHANGED_FILES"
else
  [[ "${GITHUB_EVENT_NAME:-pull_request}" == pull_request ]] || full "not a pull_request event"
  git rev-parse -q --verify HEAD^2 >/dev/null 2>&1 || full "HEAD is not a PR merge commit"
  files=$(git diff --no-renames --name-only HEAD^1 HEAD) || full "git diff failed"
fi

[[ -n "$files" ]] || { echo "modernize: no changed files" >&2; exit 0; }

while IFS= read -r f; do
  case "$f" in
    .github/workflows/* | .github/actions/* | .github/tools.yaml | scripts/ci-modernize-pkgs.sh | go.mod | go.sum | go.work | go.work.sum | Taskfile.yml | .golangci.yml | scripts/affected.sh)
      full "$f changed" ;;
  esac
done <<<"$files"

if ! pkgs=$(AFFECTED_FILES="$files" bash scripts/affected.sh --test --include-examples); then
  full "affected.sh failed"
fi
echo "modernize: $(grep -c . <<<"$pkgs" || true) affected packages" >&2
[[ -z "$pkgs" ]] || printf '%s\n' "$pkgs"
