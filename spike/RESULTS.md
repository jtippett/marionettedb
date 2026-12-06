# MarionetteDB engine spike — results

**Date:** 2026-12-06
**Versions:** MariaDB 12.3.4 (LTS, official container image), MyXQL 0.9.0, DBConnection 2.10.3, Elixir 1.20, OTP 29
**Machine:** `ryzen.local`, 16 cores, 32 GB RAM, SSD, Ubuntu 26.04, MariaDB in rootless podman with host networking
**Server configuration:** [db/my.cnf](db/my.cnf)

Raw output of every run is in [results/](results/). Each section below names the script that produced it. This is one run on one machine with nearly empty databases; treat the numbers as a first measurement, not a benchmark.

## Outcome

No stop condition was reached. The design in the spec holds, with four corrections:

1. The statement filter is needed for availability, because a tenant can raise its own session limits and reach a few features grants cannot block.
2. Tenant SQL must be sent only as single prepared statements, because MyXQL always enables multi-statement text queries.
3. The provisioning account is equivalent to root.
4. Account operations slow down linearly with the number of accounts, which sets the single-host ceiling.

## 1. Data isolation — holds

Script: `scripts/01_isolation.exs`. A tenant account, with no gateway in front of it, attacked a second tenant and the server.

| Attempt | Result |
|---|---|
| Read, insert, update, delete, drop, alter another tenant's table | Refused (1142) |
| Create a table in, rename a table into or out of, another tenant's database | Refused |
| `CREATE TABLE … AS SELECT` from, subquery on, or foreign key to another tenant's table | Refused |
| `USE`, `SHOW TABLES FROM`, `SHOW CREATE TABLE`, `HANDLER` on another tenant's database | Refused |
| Read `mysql.user`, `mysql.global_priv`, `mysql.db`; `SHOW GRANTS FOR` another account | Refused |
| Tell whether another database exists | No: identical errors for real and nonexistent names |
| Kill another tenant's session | Refused (1095) |
| Create users, grant anything, create another database, set global variables, shut down | Refused |
| `INTO OUTFILE`, `LOAD DATA`, `LOAD DATA LOCAL`; `LOAD_FILE` | Refused; `LOAD_FILE` returns `NULL` |
| Views, triggers, procedures, functions, events, temporary tables, `LOCK TABLES` | Refused |
| Non-InnoDB engines (`MEMORY`, `MyISAM`, `Aria`, `CSV`, and others) | Refused, or silently created as InnoDB |

What a tenant can see: its own database and `information_schema`; its own session only in the process list; all global status counters (571) and global variables (696), including hostname, data directory, version and port; the plugin list.

## 2. What grants do not stop

Scripts: `01_isolation.exs`, `02_limits_lifecycle.exs`, `03_driver_retests.exs`.

| Finding | Detail |
|---|---|
| Session limits are tenant-settable | `SET SESSION max_statement_time=0, max_session_mem_used=…, max_tmp_session_space_usage=0, max_recursive_iterations=…` succeeded, including as a prepared statement. `SET STATEMENT … FOR` also works. |
| `DATA DIRECTORY` works without privilege | `CREATE TABLE dd (id INT) DATA DIRECTORY='/tmp'` created `/tmp/<database>/dd.ibd`. |
| Prepared `XA` transactions outlive the session | After `XA PREPARE` and disconnect, `XA RECOVER` still listed it and InnoDB showed a running transaction. |
| User locks are server-wide | Tenant A's `GET_LOCK('shared-name')` made tenant B's return 0. |
| Executable comments run | `/*!50000 SELECT … */` and `/*M!100000 SELECT … */` both executed. |
| Multi-statement text queries run | `INSERT …; INSERT …` over the text protocol inserted both rows. The same text as a prepared statement was refused (1064). |
| A tenant can drop and recreate its own database | Including with a different character set. Grants survive. |
| A tenant can change its own password | `SET PASSWORD` succeeded; the derived password then failed. `CREATE OR REPLACE USER` restored it. |
| A tenant can alter its own database defaults | `ALTER DATABASE … CHARACTER SET latin1` succeeded. |

## 3. Grants and service accounts

- `REFERENCES` is not needed for foreign keys within a database.
- All ordinary DDL and DML worked as prepared statements: create, alter, drop and rename table; create and drop index; truncate; insert, update, delete, replace; CTEs; `INSERT … RETURNING`; `SHOW TABLES`, `SHOW CREATE TABLE`, `DESCRIBE`, `EXPLAIN`.
- **Admin reader** with `SELECT` on `` `vdb%`.* ``: reads and joins across tenant databases, reads sizes from `information_schema`, refused on `mysql` and on writes.
- **Cancellation account** with `CONNECTION ADMIN`: `KILL QUERY` took effect in about 1 ms. It cannot read data or see other sessions. It can also `SET GLOBAL max_connections`.
- **Provisioning account** with `CREATE USER`, `CONNECTION ADMIN` and the tenant privileges on `` `vdb%`.* `` with grant option: provisions, locks, kills and drops tenants; cannot create non-`vdb` databases or read `mysql`. **It changed root's password**, so it is root-equivalent. It cannot run `SHOW GRANTS FOR` a tenant.

## 4. Suspension

Script: `02_limits_lifecycle.exs`.

- `ALTER USER … ACCOUNT LOCK` refuses new logins with error 4151. Open sessions keep working.
- `KILL USER` then closed both open sessions immediately, including one in the middle of `SLEEP(30)`.
- A DBConnection pool with `backoff_type: :stop` made exactly one login attempt against a locked account and then exited.
- A second login under `MAX_USER_CONNECTIONS 1` is refused with error 1226.

## 5. Resource limits

Scripts: `02_limits_lifecycle.exs`, `03_driver_retests.exs`.

| Limit | Behaviour |
|---|---|
| Account `MAX_STATEMENT_TIME` | Stopped `SLEEP`, a large join, insert, update, delete and `ALTER TABLE`; partial writes rolled back. Overshoots during rollback: a 3 s limit returned after 5.5 s, a 1 s limit after 2.5 s. Removed by `SET SESSION max_statement_time=0`. |
| `max_tmp_session_space_usage` 256 MiB | A 1.5 GB spill failed after 2 s (error 201). |
| `max_tmp_total_space_usage` 2 GiB | With the session limit removed by the tenant, a 3 GB spill failed after 18 s (error 202). Not tenant-settable. |
| `max_session_mem_used` 64 MiB | A 600 MB in-memory temporary table was refused (1290). After the tenant raised the limit, it ran and server memory grew by 2.4 GB. |
| `max_recursive_iterations` 100,000 | Unbounded recursion stopped at the limit in 26 ms, with a warning, not an error. |
| `max_allowed_packet` 4 MiB | A larger single value returns `NULL` with a warning. Session value is read-only. Five 3 MB rows (15 MB) were returned in full. |

## 6. Driver

Script: `03_driver_retests.exs`.

- MyXQL always requests the multi-statement capability (`lib/myxql/protocol.ex`).
- `MyXQL.Client` exposes the connection ID from the handshake and separate prepare, execute, fetch and close calls.
- Login to an `ed25519` account crashes MyXQL with a `MatchError`. `IDENTIFIED BY` accounts use `mysql_native_password`.
- Bounding a `SELECT *` over one million 200-byte rows:

| Method | Rows returned | Time | BEAM memory |
|---|---:|---:|---:|
| Plain query, buffered | 1,000,000 | 1,081 ms | +696 MiB |
| Server cursor, stop at 1,001 | 1,001 | 315 ms | +0 MiB |
| `MyXQL.Client` cursor fetch | 1,001 | 268 ms | +0 MiB |
| Outer `LIMIT 1001` wrap | 1,001 | 1 ms | +0 MiB |

The wrap fails with error 1060 when the inner query has duplicate column names. `sql_select_limit` is overridden by an explicit `LIMIT`.

## 7. Cost of connecting per request

Script: `04_connect_cost.exs`. Loopback, TLS 1.3.

| Case | p50 | p95 | p99 |
|---|---:|---:|---:|
| TLS connect + `SELECT 1` + close | 2.52 ms | 2.69 ms | 3.04 ms |
| Same without TLS | 0.35 ms | 0.38 ms | 0.40 ms |
| `SELECT 1` on an open connection | 0.08 ms | 0.09 ms | 0.10 ms |
| TLS, DBConnection pool of one per request | 2.80 ms | 3.01 ms | 3.33 ms |
| 16 tenants in parallel | 4.61 ms | 7.74 ms | 9.72 ms |
| 64 tenants in parallel | 7.40 ms | 62.69 ms | 81.33 ms |

Throughput levelled off at about 3,100 requests per second from one client process; TLS handshakes are the cost.

## 8. Density

Script: `05_density.exs`. Sixteen workers provisioned databases, each with its own account and 10 tables (one secondary index each, three rows in one table).

| Databases | Tables | Provisioning rate | Connect + query p95 | Cold-table query p95 | `CREATE USER` alone | Disk | Server RSS |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 1,000 | 10,000 | 37.8 /s | 3.03 ms | 2.90 ms | 0.62 ms | 1.1 GB | 1.3 GB |
| 2,500 | 25,000 | 38.6 /s | 2.85 ms | 3.08 ms | 0.92 ms | 2.4 GB | 3.0 GB |
| 5,000 | 50,000 | 41.3 /s | 3.01 ms | 3.12 ms | 1.33 ms | 4.5 GB | 5.6 GB |
| 10,000 | 100,000 | 38.1 /s | 2.91 ms | 3.73 ms | 2.24 ms | 8.9 GB | 6.2 GB |
| 20,000 | 200,000 | 36.8 /s | 2.93 ms | 4.40 ms | 4.09 ms | 17.5 GB | 7.0 GB |
| 30,000 | 300,000 | 36.4 /s | 3.11 ms | 4.53 ms | 6.36 ms | 26.2 GB | 7.6 GB |
| 50,000 | 500,000 | 35.7 /s | 3.05 ms | 4.74 ms | 11.07 ms | 43.5 GB | 8.6 GB |

Metadata queries at each scale:

| Databases | Tenant: unscoped `information_schema.tables` | Tenant: `SHOW DATABASES` | Tenant: own columns (scoped) | Reader: size of every database | `FLUSH PRIVILEGES` |
|---:|---:|---:|---:|---:|---:|
| 1,000 | 11 ms | 3.9 ms | 3.0 ms | 0.1 s | 15 ms |
| 10,000 | 184 ms | 15.8 ms | 4.0 ms | 9.5 s | 149 ms |
| 30,000 | 345 ms | 41.8 ms | 3.9 ms | 60.4 s | 449 ms |
| 50,000 | 722 ms | 67.5 ms | 3.9 ms | 108.7 s | 760 ms |

Other observations:

- Disk settles at 89 KiB per table, all-in, in 2.1 files per table.
- The server holds one file descriptor per open table up to `innodb_open_files` (100,000 here), and stays at that ceiling.
- Under concurrent provisioning at 50,000 accounts, `CREATE USER` was 17 ms at p50 and 52 ms at p95.
- The request sampler that was meant to run during provisioning stopped after the first checkpoint because of a harness bug, so "request latency while provisioning" was measured only up to 200 databases (p95 3.4 ms).

## 9. Restart, crash recovery and backup at 50,000 databases

Scripts: `07_restart.sh`, `08_touch.exs`, `09_writeload.exs`.

| Measurement | Result |
|---|---|
| Clean shutdown | 1.9 s |
| Start until first query | 3.9 s |
| First touch of random tenants after restart, sequential | p50 3.4 ms, p95 4.2 ms |
| Same, 32 in parallel | p50 20.6 ms, p95 36.5 ms |
| Start until first query after `SIGKILL` under write load | 6.5 s (17,195 pages recovered) |
| Acknowledged inserts before the kill | 310,283 across 64 tenants |
| Tenants missing an acknowledged row afterwards | 0 |
| Tenants holding one row whose acknowledgement was lost | 51 |
| Full physical backup with `mariadb-backup` | 405 s for 44 GB |

The 51 tenants with an unacknowledged row stored are the `:outcome_unknown` case in practice: the write committed but the reply never arrived.

## 10. Noisy neighbours at 50,000 databases

Script: `11_noisy.exs`. Thirty-two ordinary tenants each made 60 requests (one indexed read and one insert) while 16 abusive tenants ran back-to-back statements within their limits.

| Abuse | p50 | p95 | p99 |
|---|---:|---:|---:|
| None | 5.3 ms | 11.4 ms | 137 ms |
| CPU-heavy joins | 23.5 ms | 42.6 ms | 58.7 ms |
| Disk spills to the session limit | 12.6 ms | 26.2 ms | 37.5 ms |
| Bulk insert, delete, table rebuild | 22.8 ms | 42.2 ms | 49.3 ms |
| All three mixed | 42.8 ms | 63.6 ms | 70.4 ms |

No request failed. The high baseline p99 is first-touch cost on cold tables in the first pass.

## 11. Statement filter

Prototype: [lib/spike/classifier.ex](lib/spike/classifier.ex), unit tests in [test/classifier_test.exs](test/classifier_test.exs) (passing). Fuzz: `scripts/06_filter_fuzz.exs`.

The fuzz generates obfuscated attack statements (comment styles, executable-comment variants, quote and escape tricks, unusual whitespace, statement stacking). Every candidate the filter accepts is run as a tenant through a prepared statement. The server is then asked which commands the session actually executed (its `Com_*` counters) and whether session limits, character set, SQL mode, user locks or tablespace locations changed. Any disagreement is a violation.

| | |
|---|---:|
| Candidates generated | 100,000 |
| Accepted by the filter | 23,095 |
| Of those, executed by the server (the rest were syntax errors) | 3,163 |
| Violations | 0 |

Accepted candidates are ones where the attack text was inert: inside a string or a real comment, or part of an allowed statement such as `CREATE TABLE … SELECT`. A first run reported 116 violations; all were a fault in the check, which had left `CREATE TABLE` out of the allowed command set. The corrected run is the one reported.

This is one run with a fixed seed and a hand-written generator. It is evidence that the lexer and the server agree on the cases tried, not proof that they always agree.

## Not covered

- Realistic data volumes, and working sets larger than the buffer pool.
- Sustained load over hours; long-term metadata and purge behaviour.
- More than 50,000 databases.
- Request latency during heavy provisioning beyond the first 200 databases.
- Deleting databases at scale (`DROP DATABASE` and `DROP USER` throughput).
- Logical export and restore.
- Network latency between gateway and database; everything here is loopback.
- TLS with certificate verification; the spike used the server's self-signed certificate unverified.
- Multiple gateway nodes.
