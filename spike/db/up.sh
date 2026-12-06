#!/usr/bin/env bash
# Start (or recreate) the spike MariaDB container on this machine with podman.
# Usage: db/up.sh [fresh]   -- "fresh" also deletes the data volume.
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
image=docker.io/library/mariadb:12.3.4
name=vdb-spike
podman rm -f "$name" >/dev/null 2>&1 || true
if [ "${1:-}" = "fresh" ]; then podman volume rm -f vdb-spike-data >/dev/null 2>&1 || true; fi
podman run -d --name "$name" --network host \
  --ulimit nofile=524288:524288 \
  -e MARIADB_ROOT_PASSWORD=spike-root \
  -e MARIADB_ROOT_HOST=127.0.0.1 \
  -v vdb-spike-data:/var/lib/mysql \
  -v "$here/my.cnf":/etc/mysql/conf.d/spike.cnf:ro \
  "$image" >/dev/null
for i in $(seq 1 120); do
  if podman exec "$name" mariadb -h127.0.0.1 -P3307 -uroot -pspike-root -e 'select 1' >/dev/null 2>&1; then
    echo "ready after ${i}s"; exit 0
  fi
  sleep 1
done
echo "server did not become ready"; podman logs --tail 40 "$name"; exit 1
