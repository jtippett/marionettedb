#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
rsync -az ryzen.local:marionettedb-spike/results/ ./results/
