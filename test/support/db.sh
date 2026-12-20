#!/usr/bin/env bash
# Starts the MariaDB server the test suite needs, on 127.0.0.1:3307.
# MARIONETTEDB_TEST_CONTAINER and MARIONETTEDB_TEST_PORT choose another name and port,
# for this script and for the suite, to leave an existing server alone.
# Usage: test/support/db.sh        (start if not running)
#        test/support/db.sh fresh  (recreate with empty data)
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
name="${MARIONETTEDB_TEST_CONTAINER:-marionettedb-test}"
port="${MARIONETTEDB_TEST_PORT:-3307}"
if [ "${1:-}" = "fresh" ]; then docker rm -f "$name" >/dev/null 2>&1 || true; fi

# A private certificate authority and a server certificate for "localhost", so the
# suite verifies TLS the way production must. A second authority is for the failure tests.
tls="$here/tls"
if [ ! -f "$tls/server-cert.pem" ]; then
  docker rm -f "$name" >/dev/null 2>&1 || true
  mkdir -p "$tls"
  for ca in ca other-ca; do
    openssl req -x509 -newkey rsa:2048 -nodes -days 3650 -subj "/CN=MarionetteDB test $ca" \
      -keyout "$tls/$ca-key.pem" -out "$tls/$ca.pem" >/dev/null 2>&1
  done
  openssl req -newkey rsa:2048 -nodes -subj "/CN=localhost" \
    -keyout "$tls/server-key.pem" -out "$tls/server.csr" >/dev/null 2>&1
  printf 'subjectAltName=DNS:localhost\n' > "$tls/san.cnf"
  openssl x509 -req -in "$tls/server.csr" -CA "$tls/ca.pem" -CAkey "$tls/ca-key.pem" -CAcreateserial \
    -days 3650 -extfile "$tls/san.cnf" -out "$tls/server-cert.pem" >/dev/null 2>&1
  chmod 644 "$tls"/*.pem
fi
if ! docker ps --format '{{.Names}}' | grep -qx "$name"; then
  docker rm -f "$name" >/dev/null 2>&1 || true
  docker run -d --name "$name" -p "127.0.0.1:$port:3306" \
    -e MARIADB_ROOT_PASSWORD=test-root -e MARIADB_ROOT_HOST=% \
    -v "$here/my.cnf":/etc/mysql/conf.d/marionettedb.cnf:ro \
    -v "$tls":/etc/mysql/tls:ro \
    mariadb:12.3.4 >/dev/null
fi
for _ in $(seq 1 120); do
  if docker exec "$name" mariadb -h127.0.0.1 -uroot -ptest-root -e 'select 1' >/dev/null 2>&1; then
    docker exec "$name" mariadb -h127.0.0.1 -uroot -ptest-root -e "
      CREATE DATABASE IF NOT EXISTS marionettedb_registry_test;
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
