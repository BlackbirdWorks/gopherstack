#!/usr/bin/env bash
# ci-modernize-pkgs.sh — print the `go fix` package arguments for CI, one per line.
#
# Pull requests: packages from scripts/affected.sh --test (changed + reverse deps, incl. via tests; a dependency
# can add a `//go:fix inline` directive, so changed-only is not enough). Prints nothing when nothing is affected.
# Prints ./... (whole tree) for non-PR events, a non-merge checkout, ci.yml changes, or any affected.sh failure.
# Changed files: CI_CHANGED_FILES (newline list, for tests) else HEAD^1..HEAD of the PR merge commit.
set -uo pipefail
cd "$(git rev-parse --show-toplevel)"

full() { echo "modernize: whole tree: $*" >&2; echo './...'; exit 0; }

if [[ -n "${CI_CHANGED_FILES+x}" ]]; then
  files="$CI_CHANGED_FILES"
else
  [[ "${GITHUB_EVENT_NAME:-pull_request}" == pull_request ]] || full "not a pull_request event"
  git rev-parse -q --verify HEAD^2 >/dev/null 2>&1 || full "HEAD is not a PR merge commit"
  files=$(git diff --no-renames --name-only HEAD^1 HEAD) || full "git diff failed"
fi

while IFS= read -r f; do
  [[ "$f" == .github/workflows/ci.yml || "$f" == scripts/ci-modernize-pkgs.sh ]] && full "$f changed"
done <<<"$files"

if ! pkgs=$(AFFECTED_FILES="$files" bash scripts/affected.sh --test); then
  full "affected.sh failed"
fi
echo "modernize: $(grep -c . <<<"$pkgs" || true) affected packages" >&2
[[ -z "$pkgs" ]] || printf '%s\n' "$pkgs"
