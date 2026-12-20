# MarionetteDB

Private, persistent SQL databases on a shared MariaDB server: one real database and two restricted accounts (read-write and read-only) per logical key, for example one per AI conversation thread. Agents write native MariaDB SQL; the application never handles credentials, physical names or connections.

**Status:** 0.3.0, for trying out. Phases 2 and 3 of the [specification](https://github.com/jtippett/marionettedb/blob/main/marionettedb-v1-spec.md) are implemented: the safe execution core, and lifecycle and administration. Hardening is under way: fault injection, verified TLS, a capacity benchmark, credential rotation and independent review are done; runbooks and testing across several machines are not. Not ready for production.

## Try it

```sh
cd examples/quickstart
./server.sh              # a throwaway MariaDB in Docker or Podman, on 127.0.0.1:3308
elixir quickstart.exs    # a tour: agent calls, what is refused, and the operator's side
iex quickstart.exs       # the same, then a prompt with the instance still running
./server.sh stop
```

## Installation

```elixir
{:marionettedb, "~> 0.3.0"}
```

Requires Elixir 1.17 or later and MariaDB 12.3. `ecto_sql` is optional and only needed for the Ecto registry and audit sink.

```elixir
children = [
  {MarionetteDB,
   name: MyApp.MDB,
   registry: {MarionetteDB.Registry.Ecto, MyApp.Repo},
   master_key: System.fetch_env!("MARIONETTEDB_MASTER_KEY"),
   host: [
     id: "db-a",
     hostname: "db-a.internal",
     ssl: [cacertfile: "/etc/ssl/db-a-ca.pem"],
     account_host: "10.0.%",
     provisioner: [username: "vdb_prov", password: prov_password],
     canceller: [username: "vdb_cancel", password: cancel_password],
     reader: [username: "vdb_reader", password: reader_password]
   ],
   audit: {MarionetteDB.Audit.Ecto, MyApp.Repo},
   export_destinations: %{local: {MarionetteDB.Export.File, dir: "/var/lib/marionettedb/exports"}}}
]

context = MarionetteDB.Context.new(MyApp.MDB, tenant_id: "acme")
{:ok, db} = MarionetteDB.open(context, "thread-123", create: true)

{:ok, _} = MarionetteDB.query(db, context, "CREATE TABLE memories (id BIGINT PRIMARY KEY AUTO_INCREMENT, content TEXT)")
{:ok, _} = MarionetteDB.query(db, context, "INSERT INTO memories (content) VALUES (?)", ["Example"])
{:ok, result} = MarionetteDB.query(db, context, "SELECT id, content FROM memories LIMIT ?", [100])

{:ok, [_, count]} =
  MarionetteDB.transaction(db, context, [
    {"INSERT INTO memories (content) VALUES (?)", ["Another"]},
    {"SELECT COUNT(*) FROM memories", []}
  ])

{:ok, schema} = MarionetteDB.describe(db, context)

# A read through the read-only account, which the server holds to SELECT.
{:ok, result} = MarionetteDB.query(db, context, "SELECT COUNT(*) FROM memories", [], access: :read)

# A write that is safe to repeat: on :outcome_unknown, call again with the same key.
{:ok, _} =
  MarionetteDB.query(db, context, "INSERT INTO memories (content) VALUES (?)", ["Once"],
    retry_key: "msg-8812")

# A database with its own name on the server and its own limits.
{:ok, orders} =
  MarionetteDB.open(context, "orders", create: true, name: "vdb-orders",
    limits: [max_database_bytes: 500 * 1_048_576, max_tables: 20, max_write_connections: 2])
```

```elixir
# A schema kept in files. Those already applied are skipped; the new ones all take effect, or none does.
files = for path <- Path.wildcard("migrations/*.sql"), do: {path, File.read!(path)}
{:ok, %{applied: ["migrations/0002_index.sql"]}} = MarionetteDB.migrate(db, context, files)
```

Every call returns `{:ok, value}` or `{:error, %MarionetteDB.Error{category: ..., message: ...}}`. The message is safe to show to an agent.

## What is implemented

- **Provisioning on demand.** `open/3` with `create: true` reserves a registry record, creates the database and account, verifies the grants, and publishes it. Concurrent creates of one key converge on one database.
- **Engine-enforced isolation.** Two accounts per database, with grants on that database only: a read-write account and a read-only one holding only `SELECT`. A call says which it needs with `access: :read` or `:write` (the default). A read-only transaction would not do: inside one, MariaDB refuses `INSERT`, `UPDATE` and `DELETE` but still runs `CREATE`, `ALTER`, `TRUNCATE` and `DROP`. The test suite attacks as both accounts directly, with no gateway in the way.
- **Statement filter.** A lexical filter that blocks what grants cannot (`SET`, `XA`, `DATA DIRECTORY`, user locks, executable comments). It is fuzzed against the real server in the test suite.
- **Bounded execution.** One short-lived connection per request, prepared statements only, a deadline with server-side cancellation, and results read through a cursor up to a row and byte limit.
- **Honest outcomes.** A write whose response is lost returns `:outcome_unknown` and is never replayed.
- **Retry keys.** With `retry_key:` a write or transaction stores its key and result in the tenant's database in the same transaction, so repeating the call with the same key answers the first result instead of running again. This settles `:outcome_unknown`. A recorded key is answered even if the database has gone over its quota since; only a new key is refused for size. See `MarionetteDB.transaction/4`.
- **Migrations.** `migrate/4` applies a set of SQL files to a copy of the database and swaps it in with one atomic statement, so a failure or crash leaves the database as it was. See [Migrations](#migrations), and read its upgrade steps before the first one. The tables a migration replaced are kept for seven days and can be put back; a lock lets a caller keep every other migration out while it checks, migrates and records the result.
- **Derived credentials.** Tenant passwords are computed from a master key and never stored, a different one for each account. One database's passwords, or the master key itself, can be rotated while everything stays in use.
- **Self-repair.** A tenant that drops its own database or changes its own password is restored on the next request.
- **Registry.** A behaviour with an Ecto implementation and an in-memory one for tests.
- **Lifecycle.** Suspend, resume, delete with a retention period, restore, and purge. Suspension locks both accounts and kills their sessions on the server, so it takes effect on every gateway node at once.
- **Per-database limits and names.** Size, table count and write connections can be set per database, at creation or later. A database can be given its name on the server. Each instance has a name prefix, so several can share one server.
- **Administration.** An inventory of every database, schema inspection, read-only SQL that can join across tenant databases, and size measurement in bounded background batches.
- **Audit.** Every privileged read and lifecycle operation is recorded before and after it happens; if the record cannot be written, the action is refused.
- **Export.** A streaming logical dump of one database to a configured destination, read from one consistent snapshot while the database stays in use.
- **Reconciler.** Finishes interrupted creations and purges, resets drifted grants, lock state and character sets, drops the copies of interrupted migrations and kept copies past their period, reports orphans, and rolls back stray XA transactions.

## Migrations

`MarionetteDB.migrate/4` takes the complete list of migration files as `{name, sql}` pairs and applies those the database does not have yet, in order of their names. Names and SHA-256 hashes are recorded inside the database; a file that was changed, removed or added out of order after the fact is refused with `:conflict`, and `error.details` names it. `MarionetteDB.migrations/2` lists what is applied.

MariaDB commits at every schema statement and cannot roll a migration back. So the library holds off new writes, copies every table to a scratch database, runs the files there as a temporary account that can reach nothing else, and puts the copy in place with one `RENAME TABLE`, which the server does wholly or not at all. The record of applied files is part of the copy and arrives with it, which is how a repeated call knows what an interrupted one achieved. The database keeps its name, accounts, grants and locks.

### The migration lock

Every migration runs under a lock that belongs to its database, on the database server, so at most one caller on any gateway node is migrating a database at a time. The lock is never waited for: a `migrate/4` that has something to apply while another caller holds the lock returns `:conflict` at once.

`migrate/4` takes the lock for itself. An application that keeps the schema's version somewhere else needs more: nobody else may migrate between its check of that version, its migration and its record of the new one. `MarionetteDB.with_migration_lock/3` holds the lock around a function, and a `migrate/4` called inside it, by the same process, runs under the lock already held:

```elixir
MarionetteDB.with_migration_lock(db, context, fn ->
  with :ok <- MyApp.check_version(site),
       {:ok, _} <- MarionetteDB.migrate(db, context, files),
       do: MyApp.commit_version(site)
end)
# {:ok, what the function returned}, or {:error, %MarionetteDB.Error{category: :conflict}} at once
```

- It is a different lock from the write hold. The write hold belongs to the session that makes the swap, which is opened for each migration; this one is held by a session of its own, for as long as the function runs, and holds no writer back.
- It ends when the function returns or raises, when the calling process dies, and when the node or its connection is lost (the server then frees it within about 30 seconds).
- It is taken on a database handle, so the database must exist: create it first with `open/3` and `create: true`. There is no lock for a key that has no database yet.
- If the lock's session is lost while the function runs, a migration under it does not swap: the last thing it does before the swap is to look whether the lock is still held by the session that took it. Should the lock be lost after that look, the swap is made, and nobody can take the lock until that migration's session has ended.
- A process started inside the function does not hold the lock.

### Undoing a migration

A migration that drops a column or a table destroys that data. So the tables a migration replaces are not dropped: the swap moves them to a database of their own, the **kept copy**, where they stay for `migration_keep_ms` (seven days by default; zero keeps nothing).

```elixir
{:ok, %{made_at: at, migrations: ["0001_init.sql"], precedes: "0002_drop.sql", size_bytes: n}} =
  MarionetteDB.Admin.kept_copy(admin, id)

{:ok, %{migrations: ["0001_init.sql"]}} = MarionetteDB.Admin.undo_migration(admin, id)
```

`MarionetteDB.Admin.undo_migration/2` **discards every write made since the migration**: it puts the kept tables back in place of the current ones with one `RENAME TABLE`, under the write hold and the migration lock. The record of applied files goes back with them, so a later `migrate/4` applies the files again. The tables that leave become the new kept copy, so a second undo undoes the first, once.

- **One per database.** A later migration replaces the kept copy of the one before, and so does an undo. Only the last migration can be undone.
- **Its name.** The kept copy is a database named the instance's `name_prefix`, `--`, 16 hex digits that identify the database, 8 random hex digits and `k`: `^<prefix>--[0-9a-f]{24}k$`, for example `vdb--5f0c2a9e41d87b3600c1e2f3k`. The scratch database a running migration works in has the same form ending in `c`. No other database of an instance has `--` in its name, so a backup script can leave out both by that prefix. A database of that form is a kept copy only if it holds a table named `marionettedb_kept`, whose `made_at` is when it was made; without one it is what an interrupted migration left.
- **Out of the tenant's reach.** The tenant's accounts hold no grant on it, and tenant SQL may not name it or the tables `marionettedb_kept` and `marionettedb_kept_next`. The reader account can read it, so an administrator with `:read_content` can look inside it with `Admin.query/4`.
- **Not charged to the tenant.** Size, file space and table count are measured on the tenant's own database only, so a kept copy never puts a database over its limits or makes its writes fail. It does take room on the storage host: up to the size of the database, for the period.
- **Its end.** The reconciler removes a kept copy older than the period and reports `:kept_copy_expired`. Purging the database removes it at once. Suspending or deleting the database leaves it; a suspended database can be undone. Exports do not include it.

### Before the first migration: a two-step upgrade

The write hold is a lock on the database server, so it covers every gateway node. But it stops only sessions that ask for it, and only releases after 0.2.0 do. **A write sent by a node running 0.2.0 or older is not held, and can be lost when the tables are swapped.**

1. Deploy this release to every node that shares the registry, with nothing calling `migrate/4` yet. Wait until no process of an older release is left, including job workers, consoles and nodes that are draining.
2. Only then enable whatever calls `migrate/4`.

To go back to an older release, do it in reverse: stop calling `migrate/4`, let a running call end, then roll back. An older release also does not know the record of applied files: it would list `marionettedb_migrations` among the tenant's tables and let tenant SQL change it.

The library assumes that **nothing else writes to a tenant database while it is migrated**. These would go around the hold:

- an operator's client or script that uses root, the provisioning account or a tenant's derived password;
- loading an export into a database that is in use;
- replication or a change-capture tool that applies changes to this server.

As a safety net, a migration compares each table's last change time before and after, and gives up with `:conflict` if one moved. Those times have a resolution of one second and the check is made just before the swap, so it misses many: against steady writes from an unheld node in our tests it stopped only about one migration in four. Do not rely on it.

### What to expect while one runs

| | |
|---|---|
| Calls on the read-write account (the default, also for reads) | Wait up to `busy_wait_ms`, then `:busy`. Nothing was applied, so they are safe to repeat |
| Calls with `access: :read` | See the old tables until the swap, the new ones after. A read transaction that spans it may get `:conflict` |
| A long read or an export | Delays the swap; beyond the time limit the migration returns `:busy` and changes nothing. An export that a swap reaches before its first read fails with `:conflict` |
| A second `migrate/4` | `:conflict` at once if it has something to apply: the first holds the migration lock. With nothing left to apply it answers as usual |
| Suspending, deleting or purging the database | Ends the migration, which returns `:conflict` and changes nothing. Once the call has returned the swap can no longer happen |
| A dump by an operator (`mariadb-dump --single-transaction`) | Can cross the swap without an error. On MariaDB 12.3.4 a dump that listed the tables before the swap and read them after exited 0 with the new record of applied files and the changed tables, but without the tables the migration added. Do not rely on error 1412: compare the schema and `marionettedb_migrations` before and after each dump, and discard and repeat any dump where they differ |
| Time | Grows with the amount of data, since every row is written twice (about 1.6 s for 200,000 rows of 500 bytes on a laptop). `migration_timeout_ms` (60 s) limits migration work. Rollback can hold writers longer and checking the outcome can delay the answer |
| A node that lost power in the middle of a write | The server may keep its session, and with it the one write connection and the hold, until `wait_timeout`. Suspending and resuming the database ends it |
| Space | The server briefly holds three copies, and two for as long as the kept copy stays. The size quota counts only the database itself |

### Not supported

- In files: parameters, `START TRANSACTION` and `COMMIT`, `DELIMITER`, views, triggers, procedures, events, sequences, system-versioned tables, and everything else `query/5` refuses. A file is UTF-8 text with `;` between statements. Its bytes are hashed as given, so a change of line endings is a change.
- In the database: a view, sequence or system-versioned table made by an operator, and a table that has rows but only generated columns, are refused with `:unsupported_sql`. A trigger makes the server refuse the swap. In each case nothing changes.
- Exports carry the tables and rows, not the record of applied files. A database loaded from one starts with no record.
- At most 64 requests can use one database's read-write account at once, whatever `max_write_connections` says.

## Administration

Administrative calls take a separate context with three independent capabilities.

```elixir
admin = MarionetteDB.Admin.Context.new(MyApp.MDB,
  principal: "alice@example.com",
  capabilities: [:inventory, :read_content, :operate])

{:ok, %{databases: page, next: cursor}} = MarionetteDB.Admin.list(admin, state: :ready, limit: 100)
{:ok, stats} = MarionetteDB.Admin.stats(admin, id)
{:ok, schema} = MarionetteDB.Admin.describe(admin, id)

# Read-only SQL as the reader account. {{name}} is replaced by a database's physical name.
{:ok, result} =
  MarionetteDB.Admin.query(admin,
    "SELECT a.content, b.content FROM {{a}}.memories a JOIN {{b}}.memories b USING (id)",
    [], databases: %{"a" => id_a, "b" => id_b})

{:ok, _} = MarionetteDB.Admin.suspend(admin, id)
{:ok, _} = MarionetteDB.Admin.resume(admin, id)
{:ok, %{location: path}} = MarionetteDB.Admin.export(admin, id, :local)
{:ok, _} = MarionetteDB.Admin.delete(admin, id, confirmation: "thread-123")   # the database's key
{:ok, _} = MarionetteDB.Admin.restore(admin, id)                              # within the retention period
{:ok, _} = MarionetteDB.Admin.purge(admin, id)                                # a deleted database, now
{:ok, _} = MarionetteDB.Admin.set_limits(admin, id, max_write_connections: 3) # nil restores the default
{:ok, findings} = MarionetteDB.Admin.reconcile(admin)
{:ok, _} = MarionetteDB.Admin.rotate_credentials(admin, id)                   # new passwords for one database
```

| Capability | Allows |
|---|---|
| `:inventory` | `list`, `get`, `stats` |
| `:read_content` | `describe`, `query` |
| `:operate` | `suspend`, `resume`, `export`, `delete`, `purge`, `restore`, `set_limits`, `reconcile`, `rotate_credentials`, `rotate_outdated` |

**Deletion** keeps the data for `deletion_retention_ms` (7 days by default). `restore/2` returns the database suspended. After the period a background worker drops the database and its accounts. Deleted data remains in host backups until those expire. An application that keeps its own deletion clock sets `auto_purge: false` in the policy, so the worker never purges, and calls `purge/2` itself; it drops a deleted database at once, whatever its retention.

**Credentials.** Tenant passwords are derived from the master key and never stored. `rotate_credentials/2` gives one database's two accounts new passwords and ends their open sessions. To replace the master key, start every node with the new key as `:master_key` and the old one in `:previous_master_keys`, call `MarionetteDB.Admin.rotate_outdated/2` until it reports `remaining: false` (about 10 ms per database; it can be stopped and resumed), then remove the old key. Each record names the key that made its password, so a node that lacks that key answers `:unavailable` rather than guessing.

**Background work.** Each instance runs a worker that purges expired deletions (unless `auto_purge` is false) and measures sizes every `maintenance_interval_ms` (60 seconds) and reconciles every `reconcile_interval_ms` (10 minutes). Set either to `nil` to turn it off. Every node may run one.

**Limits per database.** `max_database_bytes`, `max_tables` and `max_write_connections` in the policy are defaults. A database can have its own, given to `open/3` with `create: true, limits: [...]` or changed with `set_limits/3`, which also changes the account's connection limit on the server. A database with its own size limit has a file-space limit of three times that. The read-only account may hold `max_read_connections` connections (4), the read-write one `max_write_connections` (1); a request that finds them all in use waits up to `busy_wait_ms` and then answers `:busy`.

**Names.** Databases are named `vdb` and 24 random hex characters unless `open/3` is given `name:`: the prefix, `-`, and lowercase letters and digits, 64 bytes at most, never reused. The read-only account is the database's name with `_ro` added. The prefix is the host's `:name_prefix` (`vdb` by default); instances that share a server with different prefixes, for example developer checkouts and CI, never report each other's databases as orphans, as long as neither prefix plus `-` begins the other's names (`vdb` and `vdbci` are fine together). The service accounts' grants must cover `` `<prefix>%`.* ``.

**Quotas are soft.** A database measured over its `max_database_bytes` is restricted: reads, `DELETE`, `TRUNCATE` and `DROP` keep working, and statements that add or rewrite data or schema return `:quota_exceeded` with a message telling the agent how to free space. Over `max_tables`, only `CREATE TABLE` is refused. The restriction lifts by itself once a measurement shows the database back under its limit; a refused statement triggers a fresh measurement, at most every 2 seconds. Size means space in use (allocated less free), so deleting rows counts within a few seconds, although the file on disk only shrinks on `TRUNCATE`, `DROP` or a rebuild. The files themselves are limited by `max_allocated_bytes` (three times `max_database_bytes` unless set): over it, the message tells the agent to `TRUNCATE`, `DROP` or run `ALTER TABLE <name> FORCE`, which stays allowed. Both figures come from server statistics that can lag a bulk change by tens of seconds. A tenant can overshoot between background measurements, and other nodes pick up a new measurement within the registry cache time (5 seconds). `quota_action` can also be `:suspend` or `:report`.

**Restoring an export.** The dump names no database. Load it into an empty one with the stock client:

```sh
mariadb -h db-a.internal -u root -p --max-allowed-packet=64M new_database < export.sql
```

Binary values are written as hex, twice their size. The export result includes `max_statement_bytes`, the largest statement in the dump: `max_allowed_packet` must be at least that on both the client and the target server. The export never suspends the database; if the tenant creates, empties, rebuilds, renames, drops or alters a table while it runs, or a migration swaps in new tables, it fails with `:conflict` and can be run again. An export reads each table through a server cursor, so a table larger than the server-wide temporary-space limit cannot be exported.

## Storage host requirements

MariaDB 12.3 LTS, dedicated to tenant data. `MarionetteDB` checks these at start and refuses to run otherwise:

```ini
enforce_storage_engine          = InnoDB
local_infile                    = OFF
max_allowed_packet              = 4M        # 16M at most
innodb_flush_log_at_trx_commit  = 1
max_tmp_total_space_usage       = 2147483648
# sql_mode must keep STRICT_TRANS_TABLES and must not add ANSI_QUOTES or NO_BACKSLASH_ESCAPES
```

With `require_primary_keys: true` in the host options, `innodb_force_primary_key = ON` is required too, so that every tenant table has a primary key. It is off by default.

Also set per-session defaults (`max_session_mem_used`, `max_tmp_session_space_usage`, `max_recursive_iterations`); see [test/support/my.cnf](https://github.com/jtippett/marionettedb/blob/main/test/support/my.cnf).

Three service accounts are used. The provisioning account is equivalent to root on the host; protect it accordingly. The reader is optional and only needed for admin inspection, admin SQL and export; it must not have global `SELECT`. The grants below are for the default prefix `vdb`; with another `:name_prefix`, grant on `` `<prefix>%`.* `` instead.

```sql
CREATE USER 'vdb_prov'@'<gateway>' IDENTIFIED BY '…' REQUIRE SSL;
GRANT CREATE USER, CONNECTION ADMIN ON *.* TO 'vdb_prov'@'<gateway>';
GRANT SELECT, INSERT, UPDATE, DELETE, CREATE, ALTER, DROP, INDEX ON `vdb%`.* TO 'vdb_prov'@'<gateway>' WITH GRANT OPTION;
GRANT SELECT ON mysql.global_priv TO 'vdb_prov'@'<gateway>';   -- the reconciler compares accounts and grants
GRANT SELECT ON mysql.db TO 'vdb_prov'@'<gateway>';

CREATE USER 'vdb_reader'@'<gateway>' IDENTIFIED BY '…' REQUIRE SSL;
GRANT SELECT ON `vdb%`.* TO 'vdb_reader'@'<gateway>';

CREATE USER 'vdb_cancel'@'<gateway>' IDENTIFIED BY '…' REQUIRE SSL;
GRANT CONNECTION ADMIN ON *.* TO 'vdb_cancel'@'<gateway>';
```

**TLS.** Every connection to the storage host is encrypted, and the server's certificate and host name are verified: against `ssl: [cacertfile: …]` if given, otherwise against the operating system's trusted authorities. Tenant passwords and the provisioning credential cross this link. `ssl: false` and `verify: :verify_none` are refused unless the host also sets `allow_insecure_tls: true`, which exists for test environments. The server must present a certificate that names the host the gateway connects to (`ssl_cert` and `ssl_key` in the server configuration).

## When things fail

Every call returns `{:ok, value}` or `{:error, %MarionetteDB.Error{}}`; none raises because a dependency is down.

| Failure | What callers see | What happens next |
|---|---|---|
| Connection lost before a write was sent, or before `COMMIT` | `:unavailable`, with "not applied" | Nothing was changed. Safe to retry |
| Connection lost after a write or `COMMIT` was sent | `:outcome_unknown` | The change is either wholly applied or not at all. The gateway never retries. A call made with a `retry_key` can be repeated with the same key; otherwise the caller must check |
| Server stops answering | `:timeout` if the server confirms it stopped the statement, otherwise `:outcome_unknown` for writes | The session is killed after the deadline plus `cancel_grace_ms`. A caller never waits longer |
| Storage host down | `:unavailable` | Suspend, resume and delete are recorded in the registry and refuse requests on this node at once; the reconciler applies them to the host when it is back |
| Registry down | Databases used within the last `registry_ttl_ms` (5 s) keep working; then `:unavailable` | Nothing to repair |
| Node at `max_concurrent_executions` | `:busy` after `busy_wait_ms` | Clears by itself |
| The calling process is killed mid-statement | (no caller) | The server session is ended at once |
| A node or connection dies during a migration | `:unavailable`, `:timeout` or the true result, read back from the database; `:outcome_unknown` only if that read fails too | The server ends the hold with the session, so writes go on. Repeat the call with the same files. Until the interrupted call has answered and the server has ended its session, which can take up to `migration_timeout_ms`, another caller's repeat gets `:conflict`: try again. Copies left behind are dropped by the next migration, the reconciler or a purge |
| A worker dies while creating or purging a database | `:unavailable` for that call | The next `open/3` with `create: true` finishes a creation; the maintenance worker finishes a purge |

These are tested by breaking the connection at every point of a write, a transaction, a schema change, a creation, a purge, a keyed write and a migration in turn ([test/fault_test.exs](https://github.com/jtippett/marionettedb/blob/main/test/fault_test.exs), [test/migrate_fault_test.exs](https://github.com/jtippett/marionettedb/blob/main/test/migrate_fault_test.exs)).

## Registry

With Ecto, add a migration that calls `MarionetteDB.Registry.Ecto.Migration.up/0` and `MarionetteDB.Audit.Ecto.Migration.up/0` (a registry made by 0.1 needs `upgrade_from_0_1/0`; see the [changelog](https://github.com/jtippett/marionettedb/blob/main/CHANGELOG.md)), and configure `registry: {MarionetteDB.Registry.Ecto, MyApp.Repo}` and `audit: {MarionetteDB.Audit.Ecto, MyApp.Repo}`. Without an `:audit` option, audit entries are only emitted as telemetry events and nothing is kept. The registry belongs in the application's own database, not on the tenant storage host.

## Running the tests

The suite runs against a real MariaDB in Docker on `127.0.0.1:3307`:

```sh
test/support/db.sh      # start the test server (add "fresh" to recreate it)
mix test
FUZZ_CANDIDATES=100000 mix test test/filter_fuzz_test.exs   # the long fuzz run
mix test test/migrate_fault_test.exs --only server_crash    # kills and restarts the server 40 times
```

`MARIONETTEDB_TEST_CONTAINER` and `MARIONETTEDB_TEST_PORT` choose another container name and port, for `db.sh` and the suite alike.

`db.sh` generates a private certificate authority and a server certificate for `localhost` on first use, so the suite connects with verified TLS. The capacity benchmark is in [bench/](https://github.com/jtippett/marionettedb/tree/main/bench); its results are in [bench/RESULTS.md](https://github.com/jtippett/marionettedb/blob/main/bench/RESULTS.md).

## Layout

| Path | Contents |
|---|---|
| `lib/marionettedb.ex` | Public API |
| `lib/marionettedb/filter.ex` | Statement filter |
| `lib/marionettedb/executor.ex` | Deadlines, cancellation, outcome classification |
| `lib/marionettedb/provisioner.ex` | Creation saga and repair |
| `lib/marionettedb/adapter/mariadb.ex` | Provisioning, locking, cancellation and execution SQL |
| `lib/marionettedb/adapter/mariadb/conn.ex` | The only module that uses `MyXQL.Client` |
| `lib/marionettedb/adapter/mariadb/dump.ex` | The streaming exporter |
| `lib/marionettedb/adapter/mariadb/hold.ex` | The write hold |
| `lib/marionettedb/adapter/mariadb/copy_swap.ex` | Copying a database, running files on the copy, swapping it in; the kept copy and putting it back |
| `lib/marionettedb/lock.ex` | The migration lock |
| `lib/marionettedb/migrations.ex`, `lib/marionettedb/migrator.ex` | The rules for migration files; running one and settling its outcome |
| `lib/marionettedb/registry/` | Registry implementations |
| `lib/marionettedb/admin.ex` | Administrative API |
| `lib/marionettedb/lifecycle.ex` | Suspend, resume, delete, restore, purge |
| `lib/marionettedb/rotation.ex` | Password and master-key rotation |
| `lib/marionettedb/reconciler.ex` | Registry and host comparison and repair |
| `lib/marionettedb/maintenance.ex` | Background worker |
| `lib/marionettedb/audit.ex`, `lib/marionettedb/export.ex` | Audit sinks and export destinations |
| `examples/quickstart/` | A runnable tour against a throwaway server |
| `bench/` | The capacity benchmark and its [results](https://github.com/jtippett/marionettedb/blob/main/bench/RESULTS.md) |
| `spike/` | The engine spike: harness, raw results and [summary](https://github.com/jtippett/marionettedb/blob/main/spike/RESULTS.md) |
