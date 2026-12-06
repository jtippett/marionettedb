# VirtualDB

Private, persistent SQL databases on a shared MariaDB server: one real database and one restricted account per logical key, for example one per AI conversation thread. Agents write native MariaDB SQL; the application never handles credentials, physical names or connections.

**Status:** in development. Phase 2 of the [specification](virtualdb-v1-spec.md) (the safe execution core) is implemented. Suspension, deletion, the admin API, export and the reconciler are not built yet. Not ready for production.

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
     canceller: [username: "vdb_cancel", password: cancel_password]
   ]}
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

Two service accounts are needed. The provisioning account is equivalent to root on the host; protect it accordingly.

```sql
CREATE USER 'vdb_prov'@'<gateway>' IDENTIFIED BY '…' REQUIRE SSL;
GRANT CREATE USER, CONNECTION ADMIN ON *.* TO 'vdb_prov'@'<gateway>';
GRANT SELECT, INSERT, UPDATE, DELETE, CREATE, ALTER, DROP, INDEX ON `vdb%`.* TO 'vdb_prov'@'<gateway>' WITH GRANT OPTION;

CREATE USER 'vdb_cancel'@'<gateway>' IDENTIFIED BY '…' REQUIRE SSL;
GRANT CONNECTION ADMIN ON *.* TO 'vdb_cancel'@'<gateway>';
```

## Registry

With Ecto, add a migration that calls `VirtualDB.Registry.Ecto.Migration.up/0`, and configure `registry: {VirtualDB.Registry.Ecto, MyApp.Repo}`. The registry belongs in the application's own database, not on the tenant storage host.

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
| `lib/virtualdb/registry/` | Registry implementations |
| `spike/` | The engine spike: harness, raw results and [summary](spike/RESULTS.md) |
