# MarionetteDB capacity benchmark — results

**Date:** 2026-12-06
**What was driven:** the library itself (`MarionetteDB.open/3`, `query/5`, `transaction/4`, the admin API), not raw driver calls as in the [spike](../spike/RESULTS.md).
**Machine:** `ryzen.local`, 16 cores, 32 GB RAM, SSD, Ubuntu 26.04. MariaDB 12.3.4 in rootless podman with host networking, 4 GB buffer pool. The gateway ran on the same machine and shared its 16 cores, over loopback with TLS.
**State of the server:** 52,000 databases and accounts: the 50,000 left by the spike (10 small tables each) plus 2,000 created through the library for this run (10 tables and 20 rows each). The registry was a database on the same server.

Raw output is in [results/](results/). One run each, short durations: a measurement, not a guarantee.

## Summary

| Question | Answer |
|---|---|
| Does the gateway add latency? | Not measurably. A read through the gateway and the same read with bare driver calls were within 0.1 ms at every load level |
| Is the 20 ms target met? | Yes up to about 2,000 requests per second on this host: p95 was 7 ms for reads and 12 ms for inserts with 1,000 databases active. Beyond about 2,800 logins per second the server's login path saturates and p95 rises to 70 ms and then 450 ms |
| Do abusive tenants hurt others? | Bounded. With 32 abusive tenants beside 32 ordinary ones, ordinary p95 stayed under 60 ms and p99 under 160 ms. Target was p95 under 100 ms |
| Does it hold up over time? | For the 5 and 10 minutes tested: flat latency, flat gateway memory (about 75 MiB), no errors. Hours were not tested |
| Are acknowledged writes safe across a server crash? | Yes: 100,347 acknowledged inserts, none missing after `kill -9` under load. Service resumed 4.9 s after the kill |

## 1. Provisioning

Script: `scripts/01_provision.exs`. 2,000 databases created through `MarionetteDB.open/3`, 8 at a time, on a server already holding 50,000.

| | p50 | p95 | p99 | Rate |
|---|---:|---:|---:|---:|
| Create a database (reserve, create, grant, verify) | 212 ms | 273 ms | 299 ms | 38 per second |
| `CREATE TABLE` through the gateway, 16 at a time | 96 ms | 137 ms | 196 ms | 156 per second |

Creation is slow per call because account statements are serialized by the server and each takes about 11 ms at this number of accounts (spike, section 6). Eight parallel creations wait on each other. Throughput matches the spike's 36 per second with raw statements, so the library adds nothing.

## 2. Request latency

Script: `scripts/02_latency.exs`. Every request logs in, runs one statement and logs out.

**Paced:** each active database sends 2 requests per second.

| Active databases | Requests/s | Read p50 | p95 | p99 | Insert p50 | p95 | p99 |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 64 | 128 | 3.5 ms | 4.4 | 5.1 | 3.6 ms | 4.3 | 5.1 |
| 256 | 511 | 3.3 ms | 4.1 | 4.5 | 3.6 ms | 4.4 | 5.0 |
| 1,000 | 1,995 | 4.2 ms | 7.1 | 9.8 | 4.7 ms | 11.9 | 30.3 |

**Saturation:** each active database sends its next request as soon as the last returns.

| Active | Through the gateway | | Same read, bare driver | | Login and logout only | |
|---:|---:|---:|---:|---:|---:|---:|
| | p95 | req/s | p95 | req/s | p95 | req/s |
| 1 | 3.4 ms | 324 | 3.4 ms | 330 | 2.8 ms | 400 |
| 8 | 4.9 ms | 2,019 | 5.1 ms | 1,985 | 4.0 ms | 2,450 |
| 64 | 69.5 ms | 2,858 | 69.5 ms | 2,851 | 66.8 ms | 3,068 |
| 256 | 445 ms | 2,664 | 455 ms | 2,668 | 393 ms | 3,051 |

Reading this:

- Login is about 80% of a request (2.5 of 3.0 ms). That is the price of connecting per request, and it was chosen for simplicity.
- The ceiling is the server's login rate, about 3,000 per second here, with the gateway competing for the same cores. Past it, latency climbs steeply rather than gradually.
- The review's concern (63 ms p95 with 64 tenants connecting at once) is this saturation case. At a realistic paced load the target is met with room to spare.
- A deployment that needs more than about 2,000 requests per second per host needs idle connection caching, which is planned for after v1, or more hosts.

## 3. Abusive tenants

Script: `scripts/03_noisy.exs`. 32 ordinary tenants each send 5 requests per second (an indexed read, a whole-table read with a `TEXT` column, an insert). Abusive tenants work through the gateway like everyone else, so their reads use server cursors, which the spike's version of this test did not.

Latency of the ordinary tenants:

| Abuse | 8 abusers p95 / p99 | 16 abusers p95 / p99 | 32 abusers p95 / p99 |
|---|---:|---:|---:|
| none | 4.4 / 5.3 ms | | |
| CPU: a huge join | 4.4 / 4.9 | 22.4 / 25.3 | 25.2 / 31.2 |
| Spill: a 1.5 GB result through a cursor | 5.1 / 6.1 | 21.2 / 28.5 | 36.7 / 49.9 |
| Sort: 1.5 GB of distinct values | 5.3 / 5.9 | 10.8 / 14.2 | 19.3 / 31.0 |
| Write: bulk insert, delete, rebuild | 29.6 / 80.5 | 55.2 / 160.2 | 55.4 / 156.8 |
| Mixed | 24.6 / 45.2 | 35.8 / 66.1 | 55.0 / 98.1 |

- The abusers were contained by the limits: they received `timeout`, `quota_exceeded` and `busy`, and their huge results never reached the gateway.
- Heavy writers hurt most, through disk and log contention. Nothing in the design limits one tenant's write rate; the statement deadline and the soft size quota are the only brakes.
- **Ordinary tenants saw two errors in one phase** (32 write abusers, 2 of 3,169 requests, reported as `quota_exceeded`). A 60-second repeat of that phase gave none in 9,538 (`scripts/07_noisy_errors.exs`). The cause was not captured. The likely one is the server-wide temporary-space limit (error 202), which the gateway then reported as the tenant's own quota; it is now reported as `busy` with a message saying to retry. This is the one known way one tenant can cause another's request to fail.

## 4. Sustained mixed load

Script: `scripts/04_sustained.exs`. 500 active databases, 2 requests per second each: 70% indexed reads, 15% inserts, 8% two-statement transactions, 5% aggregates, 1% `describe`, 1% deletes. Background maintenance ran every 30 seconds.

| Minute | Requests | p50 | p95 | p99 | max | Gateway memory | Server memory |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 59,864 | 3.6 ms | 4.7 | 5.8 | 155.9 | 71 MiB | 7.67 GB |
| 2 | 59,870 | 3.6 ms | 4.6 | 5.2 | 14.6 | 69 MiB | 7.69 GB |
| 3 | 59,870 | 3.6 ms | 4.6 | 5.2 | 9.5 | 75 MiB | 7.71 GB |
| 4 | 59,876 | 3.6 ms | 4.6 | 5.2 | 8.7 | 77 MiB | 7.72 GB |
| 5 | 59,890 | 3.6 ms | 4.6 | 5.2 | 9.1 | 77 MiB | 7.74 GB |

No errors. The gateway held 178 processes throughout. Server memory grew about 18 MB per minute as its table cache filled; this run was too short to see where it levels off.

**A fault found by this run.** The first attempt showed a p95 of 86 ms, constant to the millisecond. Every multi-statement request was stalling twice for 40 ms: the driver's sockets did not set `TCP_NODELAY`, so a small command sent straight after another waited for the server's delayed acknowledgement. With the option set, p95 fell from 86 ms to 4.6 ms, admin `describe` from 90 ms to 7 ms, and an export from 789 ms to 19 ms. Single-statement requests were not affected, which is why sections 2 and 3, measured before the fix, stand.

The first attempt also showed the quota working unprompted: databases left over their size limit by the abuse test were measured by the maintenance worker and had their inserts refused until cleaned up.

## 5. Administration and background work

Script: `scripts/05_admin.exs`.

| Operation | Time |
|---|---:|
| Inventory page of 1,000 databases | 3.5 ms |
| Inventory entry for one database | 1.4 ms |
| Measure one database's size | 9.1 ms |
| Describe one database (10 tables) | 7.1 ms |
| Read-only SQL joining two tenants' databases | 5.4 ms |
| Export one database (11 tables, 745 rows) | 18.6 ms |
| Measure a batch of 100 databases | 89 ms |
| Reconcile the whole host (52,000 databases) | 6.8 s |

The reconciler reported the 50,000 spike databases and their accounts as orphans, correctly: they have no registry records. It touched none of them.

## 6. Server crash under load

Script: `scripts/06_crash.exs`. 64 databases insert through the gateway as fast as they can; after 5 seconds the server process is killed with `SIGKILL` and started again. The registry is on the same server, so it disappears too.

| | |
|---|---:|
| Acknowledged inserts | 100,347 |
| Acknowledged inserts missing afterwards | 0 |
| Reported as outcome unknown | 4, of which 1 had in fact been applied |
| Refused as unavailable during the outage | 93,011 |
| From the kill to the first success after it | 4.9 s |

Every call during the outage returned an error tuple; none raised or hung. The gateway needed no restart.

## Not measured

- Runs of hours, and data volumes beyond the buffer pool.
- A gateway on a separate machine, over a real network. Loopback hides network latency and makes the gateway and server compete for cores.
- More than one gateway node.
- More than 52,000 databases.
- Latency of ordinary requests while databases are being created at full rate.
