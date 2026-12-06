#!/usr/bin/env bash
# Copies the library and the benchmark harness to ryzen.local.
set -euo pipefail
cd "$(dirname "$0")/.."
rsync -az --delete --exclude _build --exclude deps --exclude spike --exclude .git --exclude 'bench/results' ./ ryzen.local:marionettedb/
