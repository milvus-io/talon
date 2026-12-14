#!/usr/bin/env bash
set -euo pipefail

# OSS-Fuzz build entrypoint for Talon.
#
# Delegates directly to `.clusterfuzzlite/build.sh` inside the checked-out
# Talon repository so ClusterFuzzLite and OSS-Fuzz share one offline build
# and `$OUT/<target>_seed_corpus.zip` packaging implementation without drift.

if [[ -n "${SRC:-}" && -d "${SRC}/talon" ]]; then
  REPO_DIR="${SRC}/talon"
elif [[ -f ".clusterfuzzlite/build.sh" ]]; then
  REPO_DIR="$(pwd)"
else
  SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
  REPO_DIR="$(cd "${SCRIPT_DIR}/../.." && pwd)"
fi

cd "${REPO_DIR}"

if [[ ! -f ".clusterfuzzlite/build.sh" ]]; then
  echo "error: expected .clusterfuzzlite/build.sh in ${REPO_DIR}" >&2
  exit 1
fi

exec bash .clusterfuzzlite/build.sh "$@"
