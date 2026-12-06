# VirtualDB

Private, persistent SQL databases on a shared MariaDB server: one real database and one restricted account per logical key, for example one per AI conversation thread. Agents write native MariaDB SQL; the application never handles credentials, physical names or connections.

**Status:** in development. Phases 2 and 3 of the [specification](virtualdb-v1-spec.md) are implemented: the safe execution core, and lifecycle and administration. Hardening (fault injection, the full capacity benchmark, runbooks, independent security review) is not done. Not ready for production.

```elixir
children = [
  {VirtualDB,
   name: MyApp.VDB,
   registry: {VirtualDB.Registry.Ecto, MyApp.Repo},
   master_key: System.fetch_env!("VIRTUALDB_MASTER_KEY"),
   host: [
     id: "db-a",
     hostname: "db-a.internal",
     ssl: [cacertfile: "/etc/ssl/db-a-ca.pem"],
     account_host: "10.0.%",
     provisioner: [username: "vdb_prov", password: prov_password],
     canceller: [username: "vdb_cancel", password: cancel_password],
     reader: [username: "vdb_reader", password: reader_password]
   ],
   audit: {VirtualDB.Audit.Ecto, MyApp.Repo},
   export_destinations: %{local: {VirtualDB.Export.File, dir: "/var/lib/virtualdb/exports"}}}
]

context = VirtualDB.Context.new(MyApp.VDB, tenant_id: "acme")
{:ok, db} = VirtualDB.open(context, "thread-123", create: true)

{:ok, _} = VirtualDB.query(db, context, "CREATE TABLE memories (id BIGINT PRIMARY KEY AUTO_INCREMENT, content TEXT)")
{:ok, _} = VirtualDB.query(db, context, "INSERT INTO memories (content) VALUES (?)", ["Example"])
{:ok, result} = VirtualDB.query(db, context, "SELECT id, content FROM memories LIMIT ?", [100])

{:ok, [_, count]} =
  VirtualDB.transaction(db, context, [
    {"INSERT INTO memories (content) VALUES (?)", ["Another"]},
    {"SELECT COUNT(*) FROM memories", []}
  ])

{:ok, schema} = VirtualDB.describe(db, context)
```

Every call returns `{:ok, value}` or `{:error, %VirtualDB.Error{category: ..., message: ...}}`. The message is safe to show to an agent.

## What is implemented

- **Provisioning on demand.** `open/3` with `create: true` reserves a registry record, creates the database and account, verifies the grants, and publishes it. Concurrent creates of one key converge on one database.
- **Engine-enforced isolation.** One account per database, with grants on that database only. The test suite attacks as a tenant account directly, with no gateway in the way.
- **Statement filter.** A lexical filter that blocks what grants cannot (`SET`, `XA`, `DATA DIRECTORY`, user locks, executable comments). It is fuzzed against the real server in the test suite.
- **Bounded execution.** One short-lived connection per request, prepared statements only, a deadline with server-side cancellation, and results read through a cursor up to a row and byte limit.
- **Honest outcomes.** A write whose response is lost returns `:outcome_unknown` and is never replayed.
- **Derived credentials.** Tenant passwords are computed from a master key and never stored.
- **Self-repair.** A tenant that drops its own database or changes its own password is restored on the next request.
- **Registry.** A behaviour with an Ecto implementation and an in-memory one for tests.
- **Lifecycle.** Suspend, resume, delete with a retention period, restore, and purge. Suspension locks the account and kills its sessions on the server, so it takes effect on every gateway node at once.
- **Administration.** An inventory of every database, schema inspection, read-only SQL that can join across tenant databases, and size measurement in bounded background batches.
- **Audit.** Every privileged read and lifecycle operation is recorded before and after it happens; if the record cannot be written, the action is refused.
- **Export.** A streaming logical dump of one database to a configured destination, read from one consistent snapshot while the database stays in use.
- **Reconciler.** Finishes interrupted creations and purges, resets drifted grants, lock state and character sets, reports orphans, and rolls back stray XA transactions.

## Administration

Administrative calls take a separate context with three independent capabilities.

```elixir
admin = VirtualDB.Admin.Context.new(MyApp.VDB,
  principal: "alice@example.com",
  capabilities: [:inventory, :read_content, :operate])

{:ok, %{databases: page, next: cursor}} = VirtualDB.Admin.list(admin, state: :ready, limit: 100)
{:ok, stats} = VirtualDB.Admin.stats(admin, id)
{:ok, schema} = VirtualDB.Admin.describe(admin, id)

# Read-only SQL as the reader account. {{name}} is replaced by a database's physical name.
{:ok, result} =
  VirtualDB.Admin.query(admin,
    "SELECT a.content, b.content FROM {{a}}.memories a JOIN {{b}}.memories b USING (id)",
    [], databases: %{"a" => id_a, "b" => id_b})

{:ok, _} = VirtualDB.Admin.suspend(admin, id)
{:ok, _} = VirtualDB.Admin.resume(admin, id)
{:ok, %{location: path}} = VirtualDB.Admin.export(admin, id, :local)
{:ok, _} = VirtualDB.Admin.delete(admin, id, confirmation: "thread-123")   # the database's key
{:ok, _} = VirtualDB.Admin.restore(admin, id)                              # within the retention period
{:ok, findings} = VirtualDB.Admin.reconcile(admin)
```

| Capability | Allows |
|---|---|
| `:inventory` | `list`, `get`, `stats` |
| `:read_content` | `describe`, `query` |
| `:operate` | `suspend`, `resume`, `export`, `delete`, `restore`, `reconcile` |

**Deletion** keeps the data for `deletion_retention_ms` (7 days by default). `restore/2` returns the database suspended. After the period a background worker drops the database and account. Deleted data remains in host backups until those expire.

**Background work.** Each instance runs a worker that purges expired deletions and measures sizes every `maintenance_interval_ms` (60 seconds) and reconciles every `reconcile_interval_ms` (10 minutes). Set either to `nil` to turn it off. Every node may run one.

**Quotas are soft.** A database measured over `max_database_bytes` is restricted: reads, `DELETE`, `TRUNCATE` and `DROP` keep working, and statements that add or rewrite data or schema return `:quota_exceeded` with a message telling the agent how to free space. Over `max_tables`, only `CREATE TABLE` is refused. The restriction lifts by itself once a measurement shows the database back under its limit; a refused statement triggers a fresh measurement, at most every 2 seconds. Size means space in use (allocated less free), so deleting rows counts within a few seconds, although the file on disk only shrinks on `TRUNCATE`, `DROP` or a rebuild. The files themselves are limited by `max_allocated_bytes` (three times `max_database_bytes` unless set): over it, the message tells the agent to `TRUNCATE`, `DROP` or run `ALTER TABLE <name> FORCE`, which stays allowed. Both figures come from server statistics that can lag a bulk change by tens of seconds. A tenant can overshoot between background measurements, and other nodes pick up a new measurement within the registry cache time (5 seconds). `quota_action` can also be `:suspend` or `:report`.

**Restoring an export.** The dump names no database. Load it into an empty one with the stock client:

```sh
mariadb -h db-a.internal -u root -p --max-allowed-packet=64M new_database < export.sql
```

Binary values are written as hex, twice their size. The export result includes `max_statement_bytes`, the largest statement in the dump: `max_allowed_packet` must be at least that on both the client and the target server. The export never suspends the database; if the tenant empties, rebuilds or drops a table while it runs, it fails with `:conflict` and can be run again. An export reads each table through a server cursor, so a table larger than the server-wide temporary-space limit cannot be exported.

## Storage host requirements

MariaDB 12.3 LTS, dedicated to tenant data. `VirtualDB` checks these at start and refuses to run otherwise:

```ini
enforce_storage_engine          = InnoDB
local_infile                    = OFF
max_allowed_packet              = 4M        # 16M at most
innodb_flush_log_at_trx_commit  = 1
max_tmp_total_space_usage       = 2147483648
# sql_mode must keep STRICT_TRANS_TABLES and must not add ANSI_QUOTES or NO_BACKSLASH_ESCAPES
```

Also set per-session defaults (`max_session_mem_used`, `max_tmp_session_space_usage`, `max_recursive_iterations`); see [test/support/my.cnf](test/support/my.cnf).

Three service accounts are used. The provisioning account is equivalent to root on the host; protect it accordingly. The reader is optional and only needed for admin inspection, admin SQL and export; it must not have global `SELECT`.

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

## Registry

With Ecto, add a migration that calls `VirtualDB.Registry.Ecto.Migration.up/0` and `VirtualDB.Audit.Ecto.Migration.up/0`, and configure `registry: {VirtualDB.Registry.Ecto, MyApp.Repo}` and `audit: {VirtualDB.Audit.Ecto, MyApp.Repo}`. Without an `:audit` option, audit entries are only emitted as telemetry events and nothing is kept. The registry belongs in the application's own database, not on the tenant storage host.

## Running the tests

The suite runs against a real MariaDB in Docker on `127.0.0.1:3307`:

```sh
test/support/db.sh      # start the test server (add "fresh" to recreate it)
mix test
FUZZ_CANDIDATES=100000 mix test test/filter_fuzz_test.exs   # the long fuzz run
```

## Layout

| Path | Contents |
|---|---|
| `lib/virtualdb.ex` | Public API |
| `lib/virtualdb/filter.ex` | Statement filter |
| `lib/virtualdb/executor.ex` | Deadlines, cancellation, outcome classification |
| `lib/virtualdb/provisioner.ex` | Creation saga and repair |
| `lib/virtualdb/adapter/mariadb.ex` | Provisioning, locking, cancellation and execution SQL |
| `lib/virtualdb/adapter/mariadb/conn.ex` | The only module that uses `MyXQL.Client` |
| `lib/virtualdb/adapter/mariadb/dump.ex` | The streaming exporter |
| `lib/virtualdb/registry/` | Registry implementations |
| `lib/virtualdb/admin.ex` | Administrative API |
| `lib/virtualdb/lifecycle.ex` | Suspend, resume, delete, restore, purge |
| `lib/virtualdb/reconciler.ex` | Registry and host comparison and repair |
| `lib/virtualdb/maintenance.ex` | Background worker |
| `lib/virtualdb/audit.ex`, `lib/virtualdb/export.ex` | Audit sinks and export destinations |
| `spike/` | The engine spike: harness, raw results and [summary](spike/RESULTS.md) |
