#!/usr/bin/env bash
# Copy the spike harness to ryzen.local (results are copied back by fetch.sh).
set -euo pipefail
cd "$(dirname "$0")"
rsync -az --delete --exclude _build --exclude deps --exclude results --exclude mix.lock ./ ryzen.local:marionettedb-spike/
