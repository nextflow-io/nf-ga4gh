#!/usr/bin/env bash
# Gets a file that a pull request's build handed over (demo.yml), by its name, which has
# a hash of all that it is made of. Only from a branch of this repository: a fork's build
# can say that anything is the machine. If there is none, the caller builds it.
#
#   reuse.sh NAME   # into out/, and says found=true to the workflow
#
# Needs gh, with GH_TOKEN, and what GitHub Actions sets.
set -euo pipefail
cd "$(dirname "$0")"
run="$(gh api "repos/$GITHUB_REPOSITORY/actions/artifacts?name=$1&per_page=100" --jq '
  [.artifacts[] | select(.expired | not) | .workflow_run
    | select(.head_repository_id != null and .head_repository_id == .repository_id)][0].id // empty')" || run=
if [ -z "$run" ]; then
  echo "no pull request has built it"
  exit 0
fi
part="$(mktemp -d)"
trap 'rm -rf "$part"' EXIT
if gh run download "$run" --repo "$GITHUB_REPOSITORY" --name "$1" --dir "$part"; then
  mkdir -p out
  mv "$part"/* out/
  echo "found=true" >> "$GITHUB_OUTPUT"
  echo "from run $run"
fi
