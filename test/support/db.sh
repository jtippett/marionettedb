#!/usr/bin/env bash
# Starts the MariaDB server the test suite needs, on 127.0.0.1:3307.
# Usage: test/support/db.sh        (start if not running)
#        test/support/db.sh fresh  (recreate with empty data)
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
name=virtualdb-test
if [ "${1:-}" = "fresh" ]; then docker rm -f "$name" >/dev/null 2>&1 || true; fi
if ! docker ps --format '{{.Names}}' | grep -qx "$name"; then
  docker rm -f "$name" >/dev/null 2>&1 || true
  docker run -d --name "$name" -p 127.0.0.1:3307:3306 \
    -e MARIADB_ROOT_PASSWORD=test-root -e MARIADB_ROOT_HOST=% \
    -v "$here/my.cnf":/etc/mysql/conf.d/virtualdb.cnf:ro \
    mariadb:12.3.4 >/dev/null
fi
for _ in $(seq 1 120); do
  if docker exec "$name" mariadb -h127.0.0.1 -uroot -ptest-root -e 'select 1' >/dev/null 2>&1; then
    docker exec "$name" mariadb -h127.0.0.1 -uroot -ptest-root -e "
      CREATE DATABASE IF NOT EXISTS virtualdb_registry_test;
      CREATE USER IF NOT EXISTS 'vdb_prov'@'%' IDENTIFIED BY 'prov-pw' REQUIRE SSL;
      GRANT CREATE USER, CONNECTION ADMIN ON *.* TO 'vdb_prov'@'%';
      GRANT SELECT, INSERT, UPDATE, DELETE, CREATE, ALTER, DROP, INDEX ON \`vdb%\`.* TO 'vdb_prov'@'%' WITH GRANT OPTION;
      GRANT SELECT ON mysql.global_priv TO 'vdb_prov'@'%';
      GRANT SELECT ON mysql.db TO 'vdb_prov'@'%';
      CREATE USER IF NOT EXISTS 'vdb_reader'@'%' IDENTIFIED BY 'reader-pw' REQUIRE SSL;
      GRANT SELECT ON \`vdb%\`.* TO 'vdb_reader'@'%';
      CREATE USER IF NOT EXISTS 'vdb_cancel'@'%' IDENTIFIED BY 'cancel-pw' REQUIRE SSL;
      GRANT CONNECTION ADMIN ON *.* TO 'vdb_cancel'@'%';"
    echo ready; exit 0
  fi
  sleep 1
done
echo "MariaDB did not become ready"; docker logs --tail 30 "$name"; exit 1
