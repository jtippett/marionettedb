# MarionetteDB — v1 Technical Specification

**Status:** Draft 3, updated with engine spike results; phases 2 and 3 of §13 are implemented (2026-12-06)
**Date:** 2026-12-06
**Target:** Elixir/OTP library, with MariaDB as the storage engine
**Working name:** `marionettedb` / `MarionetteDB` (package name availability not verified)

Phases 2 and 3 of the implementation sequence (§13) are built and tested against a real MariaDB; phase 4 is not. The engine spike (§13, step 1) has been run against MariaDB 12.3.4 and MyXQL 0.9.0; statements about engine and driver behaviour in this document were tested there unless marked **(untested)**. Raw output and the harness are in `spike/`, summarised in `spike/RESULTS.md`.

## 1. Summary

MarionetteDB gives an application large numbers of independent, persistent SQL databases on a shared database server. The first use case is giving every AI conversation thread a private database in which agents create their own tables, indexes and relationships, with no predefined application schema.

The application works with a logical database identifier. MarionetteDB handles provisioning, authentication, connections, SQL execution, administration and deletion. A database persists when no agent or application process is running. Administrators can list every database centrally and, when authorized, query the contents with native SQL.

Each logical database is a real MariaDB database with its own restricted MariaDB account. Many databases share one server. MarionetteDB is not a database engine, a SQL translation layer or a hosted service.

The hypothesis to validate is that one conventional MariaDB server can economically host tens of thousands of mostly idle, independently owned databases, with data isolation enforced by the engine and useful central administration. Capacity and security claims are release gates, not assumptions.

### 1.1 Design principle

**Data isolation is enforced by the MariaDB server alone: by grants, account settings and server configuration.** If every gateway check were bypassed, a tenant still could not reach another tenant's data. The spike confirmed this by attacking as a tenant account with no gateway in the way.

Availability is different. The spike showed that a tenant account can raise its own session limits and use a few server features that grants cannot block (§7.3). Protecting other tenants' *performance* therefore depends on the gateway's statement filter and deadlines as well as the server. The two layers have different jobs: the server protects data, and the gateway plus server together protect availability.

This principle decides several questions the first draft left open, including how much SQL parsing is needed (§7.3) and how suspension works across gateway nodes (§6).

## 2. Goals and non-goals

### 2.1 Goals

- Provision a logical database on demand, independent of any application schema or migration framework.
- Let agents define and evolve their own schemas with native MariaDB SQL, including ordinary DDL and DML.
- Enforce cross-database isolation in the engine, not by SQL rewriting, naming conventions or prompt instructions.
- Keep credentials, physical names and server placement out of agent-facing interfaces.
- Give administrators a single inventory of all databases and audited, read-only native SQL across them.
- Hold no connection, process or file handle in the application for an idle database.
- Remove a database cleanly: one lifecycle operation, with nothing left for the application to tidy up.
- Use ordinary database durability, backup and restore. No persistent application-side database files.
- Ship as an embeddable Elixir library suitable for Hex, usable behind MCP or any other interface.

### 2.2 Non-goals for v1

- **Multiple storage hosts.** v1 targets one MariaDB host. The registry records a `host_id` from the start so that placement across hosts can be added without changing the API or the schema.
- **A second engine.** No PostgreSQL adapter and no comparative benchmark in v1. The adapter boundary (§11) stays thin so one can be added later.
- **SQLite or file-per-database storage.** Rejected from operating experience: managing file lifecycles is a recurring burden and there is no easy central administrative view. Those two problems are the reason this project exists.
- Unrestricted execution of every MariaDB feature; direct credentials or wire-protocol access for agents.
- Hard per-tenant CPU, RAM, I/O or disk quotas; VM-grade isolation.
- Administrative SQL that modifies tenant data. Admin queries are read-only in v1.
- Import, cloning, per-database point-in-time recovery, live migration, failover orchestration.
- Idle connection caching. v1 connects per request (§8).
- Hosted service, web UI, billing, or a bundled HTTP/MCP server.

## 3. Architecture

```mermaid
flowchart TD
    A[Agent / application] --> G[Gateway: authorization, admission, execution]
    G --> R[Registry]
    G -->|one restricted account per database| H[MariaDB host]
    U[Authorized admin] --> M[Admin API]
    M --> R
    M -->|read-only pattern grant| H
    L[Lifecycle worker and reconciler] --> R
    L -->|provisioning account| H
```

A **logical database** is identified by an opaque MarionetteDB ID and belongs to an application tenant, optionally bound to a thread. A **host** is one MariaDB primary endpoint. The **registry** is the source of truth for identity, ownership and lifecycle state. The MariaDB server is the source of truth for relational data and for access control.

Run agent storage on dedicated database infrastructure, not the application's core database server. The registry must stay available when the agent-data host is overloaded.

### 3.1 Engine choice

MariaDB is chosen because a database is a lightweight namespace within a server, a privileged session can query across databases, accounts carry their own permissions and connection limits, and an account can be locked and its sessions killed with two statements. These properties match the administration and lifecycle model.

The spike ran this design to 50,000 databases and 500,000 tables on one 16-core, 32 GB machine without hitting a stop condition (§12.2). What it found about this unusual usage:

- **Request latency does not depend on scale.** Connecting and querying took about 3 ms at p95 from 1,000 to 50,000 databases.
- **Account operations grow linearly with the number of accounts.** `CREATE USER` took 0.6 ms at 1,000 accounts and 11 ms at 50,000. This is the cost that will limit a single host first.
- **Each table costs about 89 KiB of disk and one file.** 500,000 nearly empty tables used 43 GB.
- **Restart and crash recovery stay fast.** A clean restart took 4 seconds and recovery after a kill under write load took 6.5 seconds, with no acknowledged write lost.
- **Whole-server metadata scans are slow.** Sizing every database through `information_schema` took 109 seconds at 50,000 databases.

Pinned versions: MariaDB 12.3.4 (LTS) and MyXQL 0.9.0. InnoDB is the only table engine.

### 3.2 Components

| Component | Responsibility |
|---|---|
| Registry | Durable IDs, owners, state, policy and credential version |
| Lifecycle worker | Idempotent provisioning, suspension, deletion and purge |
| Gateway | Authorization, admission, statement filter, execution, deadlines, result limits |
| Adapter | MariaDB-specific provisioning, execution, cancellation, introspection and export |
| Admin API | Inventory, inspection, read-only queries, lifecycle controls |
| Reconciler | Detects partial provisioning, orphans, grant drift and failed deletions |
| Telemetry | Events, metrics and audit records |

## 4. Public Elixir API

Illustrative; exact names are subject to review. All calls return tagged results. Driver exceptions are not part of the contract.

```elixir
{:ok, db} = MarionetteDB.open(context, "thread-123", create: true)

{:ok, _} = MarionetteDB.query(db, context, """
  CREATE TABLE memories (
    id BIGINT PRIMARY KEY AUTO_INCREMENT,
    content TEXT NOT NULL,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
  )
  """)

{:ok, _} = MarionetteDB.query(db, context,
  "INSERT INTO memories (content) VALUES (?)", ["Example"])

{:ok, result} = MarionetteDB.transaction(db, context, [
  {"INSERT INTO memories (content) VALUES (?)", ["Another memory"]},
  {"SELECT COUNT(*) FROM memories", []}
])

{:ok, schema} = MarionetteDB.describe(db, context)
```

**Context.** `context` is created by trusted application code and names the tenant and the databases the caller may use. It is never built from agent input. It is checked on every call, in process, with no I/O.

**Handles.** A handle is a plain value holding the database ID and generation. It holds no connection, process or secret, so there is no `close`. A handle alone authorizes nothing; every call needs a context.

**Registry lookups.** Each gateway node caches registry entries for a short time (5 seconds by default). A stale entry is safe, because suspension and deletion are enforced by the server (§6): a request for a locked account fails at login, the gateway re-reads the registry, and returns the correct error.

**`query`** executes exactly one statement with optional bound parameters. The caller may tighten limits but not loosen them. Results carry columns, rows, affected rows, generated ID, elapsed time and a truncation flag. Decimals, timestamps, binary values and large integers keep their native types or a documented lossless encoding.

**`transaction`** runs a bounded list of DML and read statements on one connection and rolls back on any error. DDL is excluded because MariaDB commits implicitly around it. A standalone DDL statement is never promised to be rollbackable. There are no sessions, callbacks or open transactions across calls.

**Errors.** Stable categories: `:not_found`, `:forbidden`, `:unsupported_sql`, `:invalid_sql`, `:quota_exceeded`, `:busy`, `:timeout`, `:unavailable`, `:conflict`, `:outcome_unknown`, `:internal_error`. Engine diagnostics are passed through, sanitized, in enough detail for an agent to fix an ordinary SQL mistake. Credentials, physical names and other tenants' details are never returned.

### 4.1 Agent integration

A host application can expose MCP tools such as `sql_query`, `sql_transaction` and `sql_describe`. The host binds the thread to its database; the model does not supply the database identity as a tool argument. Tool descriptions and error responses state the dialect (MariaDB and its version), because models default to other dialects. Calls are stateless: agents cannot rely on session variables, temporary tables or connection affinity.

### 4.2 Administrative API

```elixir
MarionetteDB.Admin.list(admin_context, filters: [state: :ready], limit: 100)
MarionetteDB.Admin.stats(admin_context, database_id)
MarionetteDB.Admin.describe(admin_context, database_id)
MarionetteDB.Admin.query(admin_context, sql, params)          # read-only, may span databases
MarionetteDB.Admin.suspend(admin_context, database_id)
MarionetteDB.Admin.resume(admin_context, database_id)
MarionetteDB.Admin.export(admin_context, database_id, destination)
MarionetteDB.Admin.delete(admin_context, database_id, confirmation: token)
MarionetteDB.Admin.restore(admin_context, database_id)        # undo a delete within the retention window
```

Admin authorization is separate from agent authorization and has three independent capabilities:

| Capability | Allows |
|---|---|
| `inventory` | List databases; see owner, state, size and activity |
| `read_content` | Describe schemas and run read-only SQL against tenant data |
| `operate` | Suspend, resume, export, delete and restore |

Every use of `read_content` and `operate` is audited. Export destinations are configured by the application, never supplied by an agent.

### 4.3 Migrations

Added after v1's first phases. `migrate(db, context, files)` applies an ordered set of SQL files, all or nothing.

MariaDB commits at each DDL statement, so the files run on a copy of the database and the copy is swapped in:

1. One session of the provisioning account takes the database's migration lock, then its *write hold*: 64 named user locks (`GET_LOCK`), of which every session on the read-write account takes one before its first statement. Holding all 64 proves that no such session is open and lets none begin.
2. That session creates two scratch databases and a temporary account with the usual read-write grants on the copy alone. The account recreates the tables from `SHOW CREATE TABLE`; the session copies the rows.
3. The temporary account runs the files. Tenant SQL never runs as the provisioning account.
4. The session writes the names and hashes into `marionettedb_migrations` in the copy, drops the temporary account, checks that the database is still `ready`, and runs one `RENAME TABLE` that moves the old tables out and the new ones in. MariaDB 12.3 does this atomically, also across a crash.

Because the hold and the `RENAME` belong to one session, a lost session loses both: a copy that may have missed a write can never go live. `LOCK TABLES` was tried and does not work, because the server refuses `CREATE TABLE` (1100) and `RENAME TABLE` (1192) under it.

A lost answer is settled by taking the migration lock on a new connection, which proves the old session is gone, and reading the record.

The hold binds only writers that ask for it. A release without it must not run against the same databases (see the README's two-step upgrade).

## 5. Registry

The registry is a durable relational store reached through a behaviour, with one reference implementation in Ecto. It may live in the application's existing database. An in-memory implementation exists for tests only.

| Field | Description |
|---|---|
| `id` | Globally unique immutable ID |
| `tenant_id`, `external_key` | Unique pair for ownership and idempotent lookup |
| `host_id` | Storage host; a single value in v1 |
| `physical_name` | MariaDB database name and account name (the same string) |
| `credential_version` | Input to credential derivation (§7.2); no secret is stored |
| `state`, `generation` | Lifecycle state and a monotonic version for compare-and-set |
| `policy_id` | Limits and feature policy |
| `created_at`, `last_access_at`, `purge_after` | Lifecycle metadata |
| `last_error` | Sanitized reconciliation status |
| `stats`, `stats_at` | Cached approximate size and table count |

**Physical names** are `vdb` followed by 24 lowercase hex characters from a secure random source. This fits MariaDB identifier limits, contains neither `_` nor `%` (both are wildcards in database-level grants), and is never derived from human input. Names are never reused.

**Hot-path cost.** A query performs no registry write. `last_access_at` is tracked in memory and flushed in batches, at most once a minute per database, and is approximate. Registry reads are served from the short cache described in §4.

## 6. Provisioning and lifecycle

```
provisioning -> ready <-> suspended
ready | suspended -> pending_deletion -> purging -> deleted
pending_deletion -> suspended            (restore)
```

`deleted` is terminal. Reusing an external key allocates a fresh ID and physical name.

### 6.1 Provisioning

1. Authorize, and enforce the tenant's database-count limit.
2. Insert the registry record, with its random physical name, in state `provisioning`. The unique `(tenant_id, external_key)` constraint makes concurrent creates converge on one record.
3. On the host, using the provisioning account: `CREATE DATABASE IF NOT EXISTS` with explicit character set and collation, `CREATE OR REPLACE USER` with the derived password, then `GRANT`.
4. Verify by logging in as the new account and checking its effective grants.
5. Move to `ready` with a generation-checked update.

Every step is idempotent. The physical name is random and is recorded before anything is created, so an existing object with that name can only be left over from an earlier attempt at the same record, and re-running the statements is safe. The derived password is the same on every retry. MariaDB DDL does not share a transaction with the registry, so the sequence is a saga: a worker that dies midway leaves a `provisioning` record that any later worker completes by re-running from step 3.

### 6.2 Suspension

Suspension is enforced by the server, so it takes effect on every gateway node at once without any coordination between nodes:

1. Set state `suspended`.
2. `ALTER USER ... ACCOUNT LOCK`, which refuses new logins (error 4151). Sessions that are already open keep working.
3. `KILL USER`, which terminates those sessions and any statement in flight. Both steps are needed, in this order.

Resume unlocks the account and sets `ready`. Because v1 connects per request, there are no cached connections to invalidate.

### 6.3 Deletion

Deletion is recoverable for a retention window, because per-database point-in-time recovery is a non-goal and both agents and applications make mistakes.

1. `delete` suspends the database as above, then sets `pending_deletion` with a `purge_after` time (default 7 days, configurable, may be zero).
2. `restore` before that time returns it to `suspended`.
3. After `purge_after`, the lifecycle worker sets `purging`, runs `DROP DATABASE IF EXISTS` and `DROP USER IF EXISTS`, verifies both are gone, and sets `deleted`.

Deleted data remains in host backups until backup retention expires; the documentation must say so.

### 6.4 Reconciliation

The reconciler periodically compares the registry with the host and reports or repairs: `provisioning` and `purging` records that have stalled, databases or accounts named `vdb…` with no registry record, missing databases, lock state that disagrees with registry state, and grants that differ from policy. It never adopts or deletes an unrecorded object automatically; orphans are reported for an operator to resolve.

It also lists prepared `XA` transactions (`XA RECOVER`) and rolls back any it finds; none should exist, and one left open holds back cleanup for the whole server.

**Self-inflicted damage.** The spike found three things a tenant account can do to itself that grants cannot prevent. The statement filter blocks all three, and each is repairable if it happens anyway:

- *Drop or recreate its own database*, including with a different character set. The grants survive. The lifecycle worker recreates the database with the pinned settings when a request fails with "no database".
- *Change its own password* with `SET PASSWORD`. Login then fails; re-running provisioning (`CREATE OR REPLACE USER`) restores the derived password.
- *Alter its own database's default character set.* The reconciler resets it.

## 7. Security model

### 7.1 Threat model and guarantee

Agents are untrusted. Assume they generate deliberately malicious or obfuscated SQL, attempt cross-tenant access, and try to exhaust shared resources. The application, gateway, lifecycle worker, registry, host operating system and database administrators are trusted. Compromise of a trusted component is outside the guarantee.

**Guarantee:** a tenant account cannot read, modify or drop another logical database's data, and cannot read control-plane secrets, even if every gateway check is bypassed.

**Not guaranteed, and to be documented as limitations:**

- **Availability.** A shared server is a shared failure domain. A tenant can slow others down within the limits in §7.4.
- **Server-wide metadata.** A tenant account can read global status counters (571 of them, including connection and query counts for the whole server), configuration variables (hostname, data directory, version, port) and the plugin list. It cannot see other tenants' database names, tables, sessions or grants, and errors do not reveal whether another database exists. The statement filter blocks the statements that expose this, but the server does not.
- **Timing.** No side-channel resistance is claimed.

Mutually hostile, high-risk workloads need dedicated hosts, which are outside v1.

### 7.2 Engine-enforced authorization

One account per logical database, restricted to the gateway's network and to TLS. Every tenant connection logs in as that account. A privileged connection is never switched to a tenant identity, and a connection is never reused for a different tenant.

```sql
CREATE DATABASE IF NOT EXISTS `vdb0123abcd…`
  CHARACTER SET utf8mb4 COLLATE utf8mb4_uca1400_ai_ci;   -- exact collation pinned in the spike

CREATE OR REPLACE USER 'vdb0123abcd…'@'<gateway-network>'
  IDENTIFIED BY '<derived-secret>' REQUIRE SSL
  WITH MAX_USER_CONNECTIONS 1 MAX_STATEMENT_TIME 10;

GRANT SELECT, INSERT, UPDATE, DELETE, CREATE, ALTER, DROP, INDEX
  ON `vdb0123abcd…`.* TO 'vdb0123abcd…'@'<gateway-network>';
```

No global privileges, no grant option, no `FILE`, `PROCESS`, replication or administrative privileges, and no privileges for views, routines, triggers, events or temporary tables. `REFERENCES` is not needed: foreign keys within the database work without it, and a foreign key to another tenant's table is refused either way. With this grant set, every ordinary DDL and DML statement in the spike succeeded.

**Authentication plugin.** MyXQL crashes on MariaDB's `ed25519` plugin. Tenant accounts use `mysql_native_password`, the default for `IDENTIFIED BY`, over mandatory TLS with certificate verification.

**Derived credentials.** A tenant password is not stored. It is computed when needed as

```
HMAC-SHA256(master_key, host_id || physical_name || credential_version)
```

The registry stores only `credential_version` and `key_id`, a short public name of the master key that made the password. Rotating one account means incrementing the version and running `ALTER USER`. Replacing the master key means running every node with the new key plus the old one, rotating each account that still names the old key (resumable, about 10 ms each), then removing the old key; a node without the key a record names answers `unavailable` and changes nothing. This removes 100,000 stored secrets and makes provisioning retries idempotent. This is a settled decision: administrative convenience outweighs the concentration of risk. The cost is that the master key is a single high-value secret: it must come from the application's secret store, never appear in logs or crash reports, and have a documented rotation procedure that re-keys every account. Network restriction of the tenant accounts limits what a leaked master key allows.

**Service accounts.** Separate accounts with narrow privileges:

| Account | Privileges |
|---|---|
| Provisioning | `CREATE USER` and `CONNECTION ADMIN` globally; the tenant privilege set on `` `vdb%`.* `` with grant option; `SELECT` on `mysql.global_priv` and `mysql.db`, which the reconciler needs to compare accounts, lock state and grants |
| Cancellation | `CONNECTION ADMIN` only |
| Admin reader | `SELECT` on the pattern `` `vdb%`.* `` |

All three were tested. The admin reader reads and joins across every tenant database, sees their sizes through `information_schema`, and is refused on the `mysql` schema. It must not hold a global `SELECT`, which would expose every account's password hash.

**The provisioning account is equivalent to root.** `CREATE USER` allows changing any account's password, including root's; the spike did exactly that. MariaDB has no narrower privilege for managing accounts. The provisioning credential must be protected like a root credential. In v1 the gateway process holds it (decided, §14): it is used for provisioning, lifecycle changes and repair, never for tenant statements. It can create only `vdb…` databases and cannot read tenant data unless it grants itself access.

**The cancellation account can do slightly more than cancel.** `CONNECTION ADMIN` also allows changing connection-related global settings such as `max_connections`. It cannot read any data or see other sessions in the process list, so the gateway must supply the connection ID.

**Verifying grants.** The provisioning account cannot run `SHOW GRANTS FOR` a tenant. Verification logs in as the tenant and runs `SHOW GRANTS` for itself.

**Server configuration.** These settings carry security weight and are checked at gateway start-up; the gateway refuses to run against a host that fails the check.

- Network access limited to gateways and administrators.
- `local_infile` off; no federated or external storage engines loaded; unnecessary plugins removed.
- `enforce_storage_engine=InnoDB`. A tenant cannot change it, and every attempt to create a table in another engine either failed or produced an InnoDB table.
- A low `max_allowed_packet` (4 MiB in the spike). A larger single value comes back as `NULL` with a warning. It does not cap a whole result: five 3 MB rows were returned in full, so row and byte limits at fetch time are still needed (§8).
- A server-wide temporary-space limit, and default per-session memory, temporary-space and recursion limits (§7.4).

### 7.3 Statement filter

The filter is not needed for data isolation; grants provide that. It is needed for availability and tidiness, because the spike found things a tenant account can do that grants and configuration cannot stop:

| What the server allows a tenant | Why it matters | What stops it |
|---|---|---|
| `SET` any of its own session limits: statement time, session memory, temporary space, recursion depth | Removes every per-session resource limit | Filter |
| `SET STATEMENT … FOR …` | Same, for one statement | Filter |
| `CREATE TABLE … DATA DIRECTORY='/path'` | Writes table files anywhere the server can write, outside the data directory and its backups | Filter |
| `XA PREPARE`, then disconnect | Leaves a transaction open indefinitely, holding back cleanup server-wide | Filter; reconciler rolls back strays |
| `GET_LOCK`, however the name is written | Named locks are one namespace for the whole server; one tenant can block another's lock. The server resolves function names when backtick-quoted and without regard to case or accents, so `` `GET_LOCK`(…) `` and `ſLEEP(…)` both run | Filter, on any name in call position that the server would read as a denied function |
| Partitioned tables | 200 partitions are 200 files counted as one table | Filter |
| System-versioned tables and sequences | An export cannot reproduce them | Filter; an export that meets one fails instead of leaving it out |
| Executable comments (`/*! … */`, `/*M! … */`) | The server runs their contents, so anything hidden in one bypasses a filter that treats them as comments | Filter rejects them outright |
| Several statements in one text-protocol query | MyXQL always enables this, and the server runs them all | Prepared statements only (§8) |
| `SHOW GLOBAL STATUS`, `SHOW VARIABLES`, `SHOW PLUGINS`, `SHOW FULL PROCESSLIST`, `@@variable`, and the `information_schema` tables for status, variables, plugins and the process list | Server-wide metadata | Filter |
| Drop, recreate or alter its own database; change its own password | Self-inflicted; breaks the tenant's own access | Filter; repaired if it happens (§6.4) |

Everything else unwanted is refused by the server itself, and was tested: other tenants' data, the `mysql` schema, files (`INTO OUTFILE`, `LOAD DATA`, `LOAD_FILE`), views, routines, triggers, events, temporary tables, table locks, other storage engines, killing other sessions, and all administrative statements.

**Implementation.** A lexical classifier, not a parser. It works because of one protocol fact: every tenant statement is sent as a single prepared statement, and the server refuses to prepare more than one statement. The filter therefore never has to find statement boundaries; it only has to identify the leading keywords and spot a few bare words. A prototype is in `spike/lib/spike/classifier.ex`. It:

- rejects any text containing `/*!` or `/*M!`, anywhere, even inside a string;
- tokenizes with exact handling of string literals, quoted identifiers and comments, and fails closed on anything unterminated or ambiguous;
- treats a statement starting with `WITH` according to the statement the clause belongs to, since MariaDB accepts `WITH … UPDATE` and `WITH … DELETE` (tested on 12.3.4; it rejects `WITH … INSERT`);
- accepts only these leading forms: `SELECT`, `WITH`, `INSERT`, `UPDATE`, `DELETE`, `REPLACE`, `TRUNCATE`, `CREATE`/`ALTER`/`DROP`/`RENAME` of a `TABLE` or `INDEX`, `DESCRIBE`, `EXPLAIN`, and `SHOW` for tables, columns, indexes, `CREATE TABLE` and warnings;
- rejects a short list of bare words wherever they appear outside quotes: `DIRECTORY`, the user-lock functions, `SLEEP`, `BENCHMARK`, `OUTFILE`, `DUMPFILE`, `LOAD_FILE`;
- rejects the denied functions in call position (a name followed by `(`) whether quoted or not, treating any accented or look-alike letter as a match;
- rejects `@@`, the server-wide `information_schema` tables, and in DDL the words for partitioning, system versioning and sequences.

The gateway opens every connection with the pinned character set and SQL mode, which the filter's tokenizing rules assume. A tenant cannot change either, because that needs `SET`.

Rejected statements return `:unsupported_sql` with a message the agent can act on, for example telling it to backtick-quote a column named `directory`.

**Evidence.** The prototype was fuzzed against the real server with 100,000 obfuscated attack statements (comment tricks, executable-comment variants, quoting and escaping tricks, unusual whitespace, stacked statements). The filter accepted 23,095 of them, in every case because the attack was inert: inside a string or comment, or part of an allowed statement. Each accepted statement was run as a tenant, and the server's own per-session command counters and session state were checked afterwards. The server executed 3,163 and rejected the rest as syntax errors. In no case did the server run a command outside the allowed set, change a session limit, take a lock, or place a file outside the data directory. That is one seeded run with a hand-written generator: good evidence, not proof. The fuzz belongs in the permanent test suite, and the filter should still get independent review.

**The review found what the fuzz missed.** The generator never produced a backtick-quoted function call, and `` SELECT `GET_LOCK`('x', 0) `` passed the filter and ran. Checking the fix turned up a second form, `ſLEEP(0)`, which the server also runs. Both are now refused and in the generator, which also checks that the filter's read, write or DDL label never understates what the server ran. 20,000 candidates pass.

**Known gap.** A tenant's unfiltered query on `information_schema.tables` makes the server check every database on the host: 0.7 seconds at 50,000 databases. It returns only the tenant's own tables and is bounded by the statement deadline, but it is disproportionate work. `describe/2` should use queries scoped to the tenant's own database, which took 4 ms at any scale. Whether to restrict raw `information_schema` queries is an open question (§14).

### 7.4 Resource controls

Values are the ones used in the spike and are starting points.

| Control | Value | Enforced by | Tenant can override? |
|---|---|---|---|
| Concurrent executions per database | 1 | Server: `MAX_USER_CONNECTIONS 1` | No |
| Concurrent executions per host | Configurable | Per-node budget in the gateway; server `max_connections` as the final bound | No |
| Query deadline | 10 seconds | Gateway timer and kill; account `MAX_STATEMENT_TIME` as backup | Backup only, with `SET` |
| Transaction deadline | 20 seconds, bounded statement count | Gateway | No |
| Wait when the database is busy | Retry up to 2 seconds, then `:busy` | Gateway | No |
| SQL and parameter input | 64 KiB SQL; bounded parameters | Gateway | No |
| Result size | 1,000 rows and 2 MiB | Bounded cursor fetch (§8) | No |
| Single value size | 4 MiB | Server: `max_allowed_packet` | No |
| Temporary disk space, whole server | 2 GiB in the spike | Server: `max_tmp_total_space_usage` | No |
| Temporary disk space, per session | 256 MiB | Server: `max_tmp_session_space_usage` | Yes, with `SET` |
| Session memory | 64 MiB | Server: `max_session_mem_used` | Yes, with `SET` |
| CTE recursion depth | 100,000 rows | Server: `max_recursive_iterations` | Yes, with `SET` |
| Database size and table count | 100 MiB and 100 tables, soft | Periodic measurement; gateway refuses statements that grow the database | n/a |

The last column is why the filter must block `SET` (§7.3). With it blocked, each limit behaved as intended in the spike: a 1.5 GB spill was stopped at 256 MiB in 2 seconds, a 600 MB in-memory temporary table was refused, and runaway recursion stopped at the limit with a warning. With `SET` available, the same tenant removed its limits, took 2.4 GB of server memory, and filled the server-wide temporary allowance for 18 seconds, during which other tenants' spilling queries would fail.

**Per-database concurrency.** A second login while one is open is refused with error 1226. The gateway maps that to a short retry and then `:busy`. No state is shared between gateway nodes.

**Deadlines and cancellation.** A client timeout does not stop the server. On deadline the gateway kills the connection through the cancellation account and confirms it is gone. The connection ID comes from the login handshake, so a statement that hangs on a fresh connection can still be killed. In the spike a kill took effect in about 1 ms. A connection stays usable after `KILL QUERY`, which invites a late kill hitting a later statement; under connect-per-request the gateway kills the whole connection instead.

`MAX_STATEMENT_TIME` is a backup. It stopped reads, writes and DDL in the spike and rolled back partial writes, but it overshoots while rolling back: a 3-second limit on a large insert returned after 5.5 seconds.

**Unknown outcomes.** If a mutating statement or a `COMMIT` loses its response, return `:outcome_unknown`. Never replay it automatically. Never report a rollback that was not confirmed.

**Noisy neighbours.** With 16 abusive tenants each running CPU-heavy joins, disk spills and bulk writes back to back, within their limits, 32 ordinary tenants on the same 16-core host saw p95 request latency rise from 11 ms to 64 ms. Nothing failed. That is the measured cost of sharing a server: latency degrades by a small multiple and does not collapse. Tenants who cannot accept that need a dedicated host.

**Quotas are soft.** Size from `information_schema` is approximate and lags: after a bulk load into an empty table it stayed near zero for more than 12 seconds, and caught up within 30. Measure in the background, refuse statements that would grow a database over its limit while still allowing reads and clean-up, and enforce host-wide disk headroom. Two sizes are tracked: space in use, which `DELETE` lowers, and space allocated, which only `TRUNCATE`, `DROP` or a table rebuild lowers. Without the second, a tenant could fill and empty one table after another and hold unlimited disk while measuring as empty. File sizes from `information_schema.innodb_sys_tablespaces` would be exact, but that view lists only tablespaces the server has opened (17,922 of 506,244 files on the 50,000-database host), so it cannot be used. Do not describe these as hard quotas.

## 8. Connections and OTP structure

A supervisor owns the registry client, the lifecycle worker, the reconciler, a bounded task supervisor for executions, and telemetry. No process exists per provisioned database.

**Connect per request.** Each `query` or `transaction` opens a connection as the tenant account, runs, and closes it. Nothing is cached. This makes the server's one-connection limit an exact concurrency control across nodes, removes session-state leakage between requests, and leaves nothing to invalidate on suspension.

The spike settled the cost question. Connect, query and close over TLS took 2.5 ms at p50 and 2.7 ms at p95 on loopback, against 0.08 ms for a query on an open connection, and one gateway process sustained about 3,100 requests per second. Idle connection caching is not needed for v1.

**Driver.** Use MyXQL's low-level client (`MyXQL.Client`) directly, one short-lived connection per request, without a DBConnection pool. It returns login errors as values, exposes the connection ID from the handshake, and offers prepare, execute, cursor fetch and close as separate calls, which is exactly what bounded execution needs. A pool of one per request costs about the same (2.8 ms) but hides the connection ID until the first statement returns and retries failed logins unless told not to.

`MyXQL.Client` is not a documented public interface. Pin the MyXQL version exactly, wrap the client in one adapter module, and cover that module with tests against the real server so an upgrade that changes it fails loudly. Raising this with the MyXQL maintainers is worthwhile.

**Protocol.** Prepared statements only. Every statement in the supported surface, including all DDL, prepared successfully in the spike, so no text-protocol fallback is needed. This matters for safety: MyXQL always negotiates the multi-statement capability, and a text-protocol query containing two statements runs both, whereas a prepared statement containing two is refused by the server.

**Bounded results.** Use a read-only server cursor and fetch at most the row limit plus one. In the spike, fetching 1,001 rows from a one-million-row result used no measurable BEAM memory, against 696 MiB when the result was buffered. The server materializes the full result in temporary storage first (about 0.3 seconds for that query), which the temporary-space limits cover. Wrapping the query in an outer `LIMIT` was faster but fails on results with duplicate column names, so it is not used.

`max_allowed_packet` caps a single value at 4 MiB; the gateway also counts bytes as rows arrive and stops at the byte limit. Statements that return rows from writes (`RETURNING`) work as prepared statements, but bounding them with a cursor is **(untested)**; reject them in v1 until it is.

## 9. Durability and operations

Use InnoDB with durable commit settings (`innodb_flush_log_at_trx_commit=1`, and `sync_binlog=1` when binary logging is on), checked at start-up, or document the weaker guarantee. A successful write means the engine acknowledged it under those settings. Recovery point after host loss depends on the deployment's storage and replication. MarionetteDB does not orchestrate high availability.

Physical backup and point-in-time recovery are host-level and use standard MariaDB tooling. Back up the registry and the host, and test reconciliation after restoring them to different points in time.

**Export** is the per-database recovery unit. In v1 it is synchronous and reads one consistent snapshot: the dump is a single point in time, and the database stays in use while it is written. Nothing is suspended, so an export cannot undo an operator's suspension and exports can overlap. If the tenant empties, rebuilds or drops a table during the export, the export fails and is run again; it never writes a mix of old and new. The exporter uses a pinned dump tool or a streaming exporter, with no shell interpolation and no credentials on a command line. Restoring an export into a fresh database is tested and documented as a runbook; an import API is deferred.

Runbooks are required for host failure, master-key and credential rotation, orphan clean-up and backup restore.

## 10. Administrative visibility

The inventory lists every logical database with owner, state, last activity, cached size and table count, and policy, with filtering and cursor pagination. It reads only the registry, so it is fast regardless of the number of databases and works when the data host is down. Size and table statistics are collected by a bounded background job and are timestamped estimates.

Inspection of one database returns tables, columns, indexes and constraints on demand.

Read-only admin SQL runs as the admin reader account and may join across tenant databases, for example `vdb…a.memories` with `vdb…b.memories`. The API accepts logical database IDs and resolves them to physical names so operators do not handle physical names directly. Admin queries have their own deadlines and result limits and are audited.

**Telemetry.** Emit events for provisioning latency and failures, wait times, connection time, query duration, errors, cancellations, unknown outcomes, database size, table count and reconciler findings. Audit privileged reads and lifecycle operations with principal, database ID, action, time and outcome. Do not log SQL parameters, results or secrets by default; a query fingerprint is enough for tracing. Keep database IDs out of metric labels.

## 11. Adapter boundary

Engine-specific code sits behind one internal behaviour. There is no universal SQL abstraction.

```elixir
# Illustrative callbacks.
check_host(host)                                   # start-up configuration check
provision(host, physical_name, secret, policy)
verify(host, physical_name, policy)
lock(host, physical_name)
unlock(host, physical_name)
drop(host, physical_name)
execute(host, physical_name, secret, statements, limits)
cancel(host, connection_id)
inspect_schema(host, physical_name, options)
stats(host, physical_names)
export(host, physical_name, destination, options)
classify(statement)                                # statement filter
```

Lifecycle orchestration, authorization, the registry and policy belong in the core. Grants, the statement filter, cancellation and durability checks belong in the adapter. `execute` takes a list of statements and owns the whole connection lifecycle, because v1 never exposes a connection to the core.

## 12. Verification and release gates

### 12.1 Acceptance criteria

All security-critical tests run against a real, pinned MariaDB.

- **Isolation.** Logging in directly as a tenant account, bypassing the gateway entirely, cannot read, write or drop another database, read the `mysql` schema, or escalate privileges. This suite is the security boundary's test and is the most important in the project.
- **Metadata.** What a tenant account can see through `SHOW`, `information_schema` and error messages is enumerated and matches the documented limitations.
- **Admin reader.** The admin reader can read every tenant database and cannot read the `mysql` schema.
- **Provisioning.** Concurrent creates for one key converge on one database. Killing the worker after each provisioning and purge step converges on the correct state.
- **Lifecycle.** After suspend or delete, a request from a different gateway node fails immediately, and in-flight sessions are terminated. Restore within the retention window recovers all data.
- **Concurrency.** Simultaneous requests for one database from several nodes never execute concurrently.
- **Bounded execution.** Slow queries, lock waits, huge results, a single huge value, large temporary spills and deep recursion neither exhaust the BEAM nor fill the host's disk. Deadlines kill the server-side session.
- **Outcomes.** Lost responses to writes surface as `:outcome_unknown` and are never replayed.
- **Migrations.** Cutting the connection at every point, killing any of its sessions, or killing the server leaves the database wholly before or wholly after the migration, with a true answer; a repeat applies each file once; no write accepted on any node is lost.
- **Statement filter.** Executable comments, multiple statements and disallowed statements are rejected; a fuzzing run finds no statement the filter accepts that the classifier mis-tokenizes.
- **Durability.** Restarting the gateway or the host loses no acknowledged commit. A host backup and a single-database export both restore.
- **Audit.** Privileged reads and lifecycle operations are recorded, without secrets.

Publish the limitations and obtain an independent security review before multi-customer production use.

### 12.2 Capacity benchmark

MariaDB only, on recorded hardware, versions and configuration.

| Logical databases | Tables at 10 per database | Concurrently active |
|---:|---:|---:|
| 1,000 | 10,000 | 10–100 |
| 10,000 | 100,000 | 100–500 |
| 50,000 | 500,000 | 100–1,000 |

Measure at each scale:

- login latency and `CREATE USER` / `DROP USER` latency, idle and under query load;
- provisioning throughput;
- idle server memory, and disk used by empty databases and tables;
- open files and table-cache behaviour;
- connect-plus-query latency at p50, p95 and p99;
- `information_schema` and stats-collection cost;
- crash-recovery time after an unclean shutdown;
- physical backup duration;
- effect of an abusive tenant on other tenants' latency.

Include steady state, the period just after restart, and sustained runs.

**Spike results** on one 16-core, 32 GB virtual machine with SSD storage, MariaDB in a container, 4 GB buffer pool, 10 small tables per database:

| Databases | Connect + query, p95 | `CREATE USER` | Size-of-every-database query | Disk | Server memory |
|---:|---:|---:|---:|---:|---:|
| 1,000 | 3.0 ms | 0.6 ms | 0.1 s | 1.1 GB | 1.3 GB |
| 10,000 | 2.9 ms | 2.2 ms | 9.5 s | 8.9 GB | 6.2 GB |
| 30,000 | 3.1 ms | 6.4 ms | 60 s | 26 GB | 7.6 GB |
| 50,000 | 3.1 ms | 11.1 ms | 109 s | 43 GB | 8.6 GB |

At 50,000 databases: provisioning ran at 36 databases per second throughout; a clean restart took 4 seconds; recovery after a kill under write load took 6.5 seconds and lost none of 310,283 acknowledged inserts; a full physical backup took 405 seconds for 44 GB. The server holds one open file per open table, up to its configured limit of 100,000.

**Library benchmark** ([bench/RESULTS.md](bench/RESULTS.md)), same machine, driving the library itself with 52,000 databases on the server:

| Measure | Result |
|---|---|
| Gateway overhead on a request | None measurable: within 0.1 ms of bare driver calls at every load |
| Read p95, 1,000 databases active at 2 requests per second each | 7.1 ms (inserts 11.9 ms) |
| Ceiling | About 3,000 logins per second; past it p95 rises to 70 ms and then 450 ms |
| Ordinary tenants' p95 beside 32 abusive tenants | 25 to 55 ms depending on the abuse; p99 up to 157 ms |
| Sustained mixed load, 1,000 requests per second for 5 minutes | p95 4.6 ms, no errors, gateway memory flat at about 75 MiB |
| Server killed under load through the gateway | 100,347 acknowledged inserts, none lost; serving again 4.9 s after the kill |
| Reconciling the whole host | 6.8 s |

The latency target holds at paced load. It does not hold when every tenant reconnects as fast as it can, which is the case the review measured; that ceiling is the server's login rate and is the argument for idle connection caching after v1.

These numbers are from nearly empty databases with short runs. Not yet measured: realistic data volumes, sustained mixed load over hours, behaviour when the working set exceeds the buffer pool, and anything above 50,000 databases.

**Targets for v1**, now grounded in measurement: 10,000 databases of 10 tables each with 100 concurrently active on one host of this class; p95 for a simple request, including connection, under 20 ms on a same-region network; crash recovery under 60 seconds; under the abusive-tenant test, other tenants' p95 stays under 100 ms. Set the default placement capacity at 10,000 databases per host until the unmeasured cases above are covered. Make no claim about 100,000 databases per host without data.

**Implications for the design:**

- The stats job must be incremental. Measure a bounded batch of databases per run, most recently active first; never one query over the whole host.
- Per-account operations cost about 0.2 ms per thousand existing accounts. At 100,000 accounts provisioning would take roughly 25 ms per statement, which is the first limit a single host would reach.
- Open-file limits must be sized to the table count that is active at once, not the total.

## 13. Implementation sequence

1. **Engine spike. Done.** No stop condition was reached: isolation holds without a parser, temporary-space exhaustion is contained by a server-wide limit, and login and recovery cost are flat to 50,000 databases. Decisions taken from the results:
   - *Statement filter:* the lexical classifier is sufficient, on the condition that all tenant SQL is sent as single prepared statements. No parser and no structured DDL tools.
   - *Connections:* connect per request. No idle cache in v1.
   - *Result bounding:* server cursor.
   - *Export:* the spike produced no evidence either way. It stays in v1 as specified in §9.
2. **Safe execution core. Done.** Registry (Ecto and in-memory), authorization context, provisioning with repair, and a `query`/`transaction`/`describe` path with the statement filter, deadlines, cancellation, bounded results and unknown-outcome handling. The isolation suite and the filter fuzz run in the test suite against a real MariaDB. Three open questions from §14 were given working answers so the build could proceed, and remain open for review: the adapter uses `MyXQL.Client` behind one wrapper module with the version pinned; the provisioning credential is configured per host and used only by provisioning and repair, in the same process as the gateway; raw `information_schema` queries are allowed and bounded by the deadline.
3. **Lifecycle and administration. Done.** Suspend, resume, delete with retention, restore, purge, the reconciler, inventory, inspection, read-only admin SQL, audit and export, with a background worker for purging, size measurement and reconciliation. Choices made while building it, open for review:
   - *Export* (revised after review, see below) is a streaming exporter inside the library, not a dump tool: no binary to install or pin, no shell, no credentials on a command line. A test loads an export with the stock client and compares every table by checksum. Limits: it reads through a server cursor, so a table larger than the server-wide temporary-space limit cannot be exported; and loading a value larger than half `max_allowed_packet` needs that limit raised.
   - *Soft quotas restrict growth* instead of suspending. Suspending, as §7.4 first proposed, leaves a tenant unable to delete data to get back under its limit. A database over its size limit keeps reads, `DELETE`, `TRUNCATE` and `DROP`; statements that can grow it return `:quota_exceeded`. Over the table limit only `CREATE TABLE` is refused. This is enforced by the gateway from the stored measurement, and lifts when a new measurement is under the limit. Size is measured as space in use (allocated less free), which was tested: after deleting 90% of a 63 MB table the figure fell to 2 MB within 5 seconds, while the file stayed at 67 MB until `TRUNCATE`. Suspension and report-only remain as policy options.
   - *Delete confirmation* is the database's external key, not a generated token.
   - *Admin SQL* names databases with `{{placeholder}}` markers mapped to IDs, replaced by physical names before the statement runs.
   - *Audit* writes an entry before the action and another after it, and refuses the action if the first cannot be written. The default sink only emits telemetry; a durable Ecto sink is provided.
   - *The provisioning account* also needs `SELECT` on `mysql.global_priv` and `mysql.db` (§7.2).
   - *Resume* takes effect on other nodes at once: a node re-reads the registry before refusing a request for a database its cache says is not ready.
   - *Found on the way:* MyXQL raises on geometry values and on `TIME` values beyond one day. A query returning one now fails with `:invalid_sql` and a message saying how to convert it, instead of an internal error.
   - *Independent review (Gemini, 2026-12-06)* found no way across the isolation boundary, and found real faults around it, now fixed and tested:
     - the filter accepted backtick-quoted and look-alike function names, `SHOW FULL PROCESSLIST`, `@@variables`, partitioned and system-versioned tables;
     - a result could take about 100 times its byte limit in gateway memory, because whole batches were decoded before being counted. Rows are now counted packet by packet, and what is held never exceeds the limit by more than one row;
     - filling and emptying tables hid disk use from the size quota. Allocated space is now limited as well (three times the size limit by default), and `ALTER TABLE … FORCE` stays available to give it back;
     - export suspended the database, and so could undo an operator's suspension or break a concurrent export. It now reads a consistent snapshot and suspends nothing. It also skipped system-versioned tables and rows of tables with only generated columns without saying so;
     - resume unlocked the account before recording the change, and a repair acting on a stale record could unlock a suspended database. The record now changes first, accounts are re-created locked when they should be, and after any lock, unlock or repair the record is read again and the host corrected if it changed meanwhile;
     - `open/3` could not take over a creation that had died, and served stale "suspended" answers on other nodes;
     - the reference registry compared tenant ids and keys without regard to case on MySQL and MariaDB;
     - a deadline that fired as a connection completed could report a write as a plain timeout; a failure after a write could be reported as invalid SQL;
     - admin SQL replaced placeholders inside string literals, did not check parameters, and did not audit databases named directly;
     - the start-up check did not test the cancellation account.
   - *Still open from that review:* master-key rotation has no mechanism; the 20 ms added-latency target is unsupported at high parallelism (63 ms at the 95th percentile with 64 tenants connecting at once); the noisy-neighbour test did not use server cursors, so temporary-space exhaustion by several tenants at once is unmeasured; the reconciler does not check per-account statement time or table-level grants.
4. **Hardening and release. In progress.**
   - *Done:* fault injection; verified TLS; the capacity benchmark above; the filter fuzz at 20,000 candidates; one independent review and its fixes.
   - *Fault injection* breaks or stalls the connection at every point of a write, a transaction, a schema change, a creation and a purge, and checks what the caller was told against what the server did. No case gave a wrong answer or ran anything twice. It found two faults, now fixed: a registry outage raised an exception instead of returning an error, and a caller killed mid-statement left the statement running on the server until the account's own time limit.
   - *The benchmark* found a third: without `TCP_NODELAY`, every multi-statement request stalled twice for 40 ms. Fixing it took transaction p95 from 86 ms to under 5 ms.
   - *TLS* always verifies the server certificate and host name. Turning that off needs an explicit `allow_insecure_tls`.
   - *Known and accepted:* one tenant can still cause another's large read to fail by helping exhaust the server-wide temporary-space limit. It happened twice in 3,169 requests under 32 abusive writers and is reported as `:busy`. Nothing limits a tenant's write rate except the statement deadline and the soft quota.
   - *Done since:* credential and master-key rotation (`MarionetteDB.Admin.rotate_credentials/2`, `rotate_outdated/2`); a runnable quickstart (`examples/quickstart`); Hex package metadata and documentation build.
   - *Not done:* a gateway on a separate machine and more than one gateway node; runs of hours; runbooks; publishing to Hex.
   - *Second review (done):* an independent reviewer went over everything changed since the first review, running its claims against the server. Fixed from it: the blocked `information_schema` tables were readable by spelling a name with a letter the server folds (`information_ſchema`); one row of many large values was assembled whole in gateway memory before the byte limit applied (a 133 MB row against a 2 MB limit); an export could succeed yet not load if a column was added in place while it ran; a repair or a late creation worker racing a purge or suspension could leave an account open; an audit entry had no outcome when the registry failed mid-operation; backticked table names such as `` `sleep` `` were refused in `CREATE TABLE` and `INSERT`.
   - *Left from the second review:* size in use can under-count by a few megabytes of preallocated space; over the allocated-space limit any `ALTER TABLE` is allowed, not only `FORCE`; a stalled creation is taken over by wall-clock time, so nodes need roughly agreeing clocks; a truncated read can still pull a large batch over the network before dropping it; an export holds a whole row in memory, however large.

**After v1:** multiple hosts and placement, idle connection caching, import and cloning, asynchronous export, a PostgreSQL adapter.

## 14. Open questions

- Should raw `information_schema` queries be restricted, given that an unscoped one scans the whole host (§7.3)?
- What retention window should deletion default to (currently 7 days)?
- Is server-wide status and variable visibility, blocked only by the filter, acceptable to the intended customers?
- How should the per-node execution budget be set when the number of gateway nodes changes?
- What are the backup recovery objectives, and how long may deleted data remain in backups?
- Should admin content access require tenant consent, and who in the integrating application owns that policy?

**Decided (2026-12-06):**

- *The gateway holds the provisioning credential.* It is root-equivalent on the storage host (§7.2), and keeping it in the gateway process is the convenient default. A separate provisioning deployment can be offered later as a more secure alternative; it is not planned for v1.
- *MyXQL's low-level client is acceptable as a dependency.* It stays behind one wrapper module with the MyXQL version pinned exactly (§8).
- *Only operators delete and restore.* Agents and tenant contexts have no delete or restore call. The application does both through the admin API with the `operate` capability.

## 15. Changes from draft 1

| Area | Draft 1 | Draft 2 |
|---|---|---|
| Security boundary | Grants primary, parser as second layer | Server enforces everything security-critical; gateway filter is hygiene only (§1.1) |
| SQL policy | Dialect-aware parser required | Lexical classifier; parser only if the spike finds a need (§7.3) |
| Suspension and deletion | Gateway invalidation across nodes | Account lock and session kill on the server (§6.2) |
| Deletion | Immediate drop | Recoverable for a retention window (§6.3) |
| Per-database concurrency | Gateway coordination, 2 connections | Server limit of 1 connection, no coordination (§7.4) |
| Credentials | Stored secret per database | Derived from a master key (§7.2) |
| Admin read access | Unspecified privileged account | Pattern grant that excludes system schemas (§7.2) |
| Connections | Optional idle cache | Connect per request; cache deferred (§8) |
| Registry | Checked and updated per operation | Short cache; batched access times (§5) |
| Resource limits | Deadlines and result size | Adds session memory, temporary space, recursion and packet size (§7.4) |
| Scope | Multi-host fleet, PostgreSQL benchmark | Single host; both deferred (§2.2) |
| Sequence | Execution safety in phase 3 | Execution safety in phase 2 (§13) |
| Benchmark | Tables and databases | Adds account count, login latency, crash recovery, backup time (§12.2) |
| SQLite | Non-goal, no reason given | Non-goal, with the reason (§2.2) |
| Handles | Expiry semantics undefined | Plain values, no resources, no `close` (§4) |

Draft 3 applies the spike results. The changes of substance from draft 2: the statement filter is load-bearing for availability, not just hygiene (§1.1, §7.3); tenant SQL must be sent as prepared statements only (§8); the provisioning account is acknowledged as root-equivalent (§7.2); `REFERENCES` is dropped from the grant set; the driver is MyXQL's low-level client (§8); and capacity targets are based on measurements (§12.2).

## 16. References

- MariaDB [CREATE USER and account resource limits](https://mariadb.com/docs/server/reference/sql-statements/account-management-sql-statements/create-user)
- MariaDB [GRANT](https://mariadb.com/docs/server/reference/sql-statements/account-management-sql-statements/grant)
- MariaDB [Query limits and timeouts](https://mariadb.com/docs/server/ha-and-performance/optimization-and-tuning/query-optimizations/query-limits-and-timeouts)
- MariaDB [Server system variables](https://mariadb.com/docs/server/server-management/variables-and-modes/server-system-variables)
- MyXQL [driver API](https://myxql.hexdocs.pm/MyXQL.html) and [usage](https://myxql.hexdocs.pm/readme.html)
