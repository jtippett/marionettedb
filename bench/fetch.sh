#!/usr/bin/env bash
# Copies benchmark output back from ryzen.local.
set -euo pipefail
cd "$(dirname "$0")"
rsync -az ryzen.local:marionettedb/bench/results/ results/
