#!/usr/bin/env bash
# Starts a throwaway MariaDB for the quickstart on 127.0.0.1:3308.
# Usage: ./server.sh         start (if not running) and create the service accounts
#        ./server.sh stop    remove the container and its data
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
name=marionettedb-quickstart
engine="$(command -v docker || command -v podman)" || { echo "docker or podman is required"; exit 1; }

if [ "${1:-}" = "stop" ]; then "$engine" rm -f "$name" >/dev/null 2>&1 || true; echo stopped; exit 0; fi

if ! "$engine" ps --format '{{.Names}}' | grep -qx "$name"; then
  "$engine" rm -f "$name" >/dev/null 2>&1 || true
  "$engine" run -d --name "$name" -p 127.0.0.1:3308:3306 \
    -e MARIADB_ROOT_PASSWORD=quickstart-root -e MARIADB_ROOT_HOST=% \
    -v "$here/my.cnf":/etc/mysql/conf.d/marionettedb.cnf:ro \
    docker.io/library/mariadb:12.3.4 >/dev/null
fi

for _ in $(seq 1 120); do
  if "$engine" exec "$name" mariadb -h127.0.0.1 -uroot -pquickstart-root -e 'select 1' >/dev/null 2>&1; then
    "$engine" exec "$name" mariadb -h127.0.0.1 -uroot -pquickstart-root -e "
      CREATE USER IF NOT EXISTS 'vdb_prov'@'%' IDENTIFIED BY 'prov-pw' REQUIRE SSL;
      GRANT CREATE USER, CONNECTION ADMIN ON *.* TO 'vdb_prov'@'%';
      GRANT SELECT, INSERT, UPDATE, DELETE, CREATE, ALTER, DROP, INDEX ON \`vdb%\`.* TO 'vdb_prov'@'%' WITH GRANT OPTION;
      GRANT SELECT ON mysql.global_priv TO 'vdb_prov'@'%';
      GRANT SELECT ON mysql.db TO 'vdb_prov'@'%';
      CREATE USER IF NOT EXISTS 'vdb_reader'@'%' IDENTIFIED BY 'reader-pw' REQUIRE SSL;
      GRANT SELECT ON \`vdb%\`.* TO 'vdb_reader'@'%';
      CREATE USER IF NOT EXISTS 'vdb_cancel'@'%' IDENTIFIED BY 'cancel-pw' REQUIRE SSL;
      GRANT CONNECTION ADMIN ON *.* TO 'vdb_cancel'@'%';"
    echo "ready on 127.0.0.1:3308"; exit 0
  fi
  sleep 1
done
echo "MariaDB did not become ready"; "$engine" logs --tail 30 "$name"; exit 1
