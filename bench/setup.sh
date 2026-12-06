#!/usr/bin/env bash
# Creates the registry database and service accounts on the benchmark server (run on ryzen.local).
set -euo pipefail
podman exec vdb-spike mariadb -h127.0.0.1 -P3307 -uroot -pspike-root -e "
  CREATE DATABASE IF NOT EXISTS bench_registry;
  CREATE USER IF NOT EXISTS 'vdb_prov'@'127.0.0.1' IDENTIFIED BY 'prov-pw' REQUIRE SSL;
  GRANT CREATE USER, CONNECTION ADMIN ON *.* TO 'vdb_prov'@'127.0.0.1';
  GRANT SELECT, INSERT, UPDATE, DELETE, CREATE, ALTER, DROP, INDEX ON \`vdb%\`.* TO 'vdb_prov'@'127.0.0.1' WITH GRANT OPTION;
  GRANT SELECT ON mysql.global_priv TO 'vdb_prov'@'127.0.0.1';
  GRANT SELECT ON mysql.db TO 'vdb_prov'@'127.0.0.1';
  CREATE USER IF NOT EXISTS 'vdb_reader'@'127.0.0.1' IDENTIFIED BY 'reader-pw' REQUIRE SSL;
  GRANT SELECT ON \`vdb%\`.* TO 'vdb_reader'@'127.0.0.1';
  CREATE USER IF NOT EXISTS 'vdb_cancel'@'127.0.0.1' IDENTIFIED BY 'cancel-pw' REQUIRE SSL;
  GRANT CONNECTION ADMIN ON *.* TO 'vdb_cancel'@'127.0.0.1';"
echo ok
