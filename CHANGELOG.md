# Changelog

All notable changes to this project are documented here. The format is based on
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project
adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## 0.3.1 - 2026-12-20

### Added

- `MarionetteDB.with_migration_lock/3` runs a function while its process holds the database's migration lock, a lock on the database server that at most one caller on any gateway node holds at a time. It is never waited for: a second caller gets `:conflict` at once. A `migrate/4` called inside the function, by the same process, runs under it. The lock ends with the function, the calling process or the node. If its session is lost, a migration under it does not swap.
- A migration keeps the tables it replaced, for the new policy option `migration_keep_ms` (7 days; zero keeps none). `MarionetteDB.Admin.kept_copy/2` describes the kept copy and `MarionetteDB.Admin.undo_migration/2` puts it back in place, discarding the writes made since, with the record of applied migrations to match. The tables that leave become the new kept copy, so an undo can itself be undone once. A database has at most one kept copy: the next migration replaces it.
- The kept copy is a database named `<name_prefix>--<16 hex><8 hex>k`. The tenant's accounts cannot reach it, it counts towards none of the tenant's limits, exports leave it out, and a purge removes it.
- Reconciler finding `:kept_copy_expired`, for a kept copy removed at the end of its period.

### Changed

- **`migrate/4` takes the database's migration lock**, so a second `migrate/4` with something to apply no longer waits for the first: it returns `:conflict` at once, as does one made while another caller holds the lock. A call with nothing to apply is answered as before. A caller that used to rely on the wait should try again on `:conflict`.
- A migration needs room for the kept copy until it expires, and the reconciler opens one connection per database that has one.
- The scratch database that receives the old tables ends in `k`, where 0.3.0 used `o` and dropped it. Leftovers named with `o` are still cleared away.
- Tenant SQL may not name the tables `marionettedb_kept` and `marionettedb_kept_next`.
- `MarionetteDB.Adapter.MariaDB.sweep_migration/3` takes the period to keep and returns `%{leftover:, expired:}`.

### Upgrading from 0.3.0

No registry migration and no new grants. Deploy to every node before relying on either addition: a node still running 0.3.0 migrates without the lock, and neither keeps a copy nor removes one, so after its migration an older kept copy would be the one put back. A tenant that already has its own table named `marionettedb_kept` or `marionettedb_kept_next` must rename it first.

## 0.3.0 - 2026-12-20

### Added

- `MarionetteDB.migrate/4` applies a list of SQL migration files in order of their names, all or nothing: the files run on a copy of the database, which one atomic `RENAME TABLE` puts in place. Applied files are recorded by name and SHA-256 inside the database, and a changed, missing or out-of-order file is refused. `MarionetteDB.migrations/2` lists them.
- A write hold on the database server, shared by all gateway nodes, that keeps writes from being lost while a migration runs. It ends with the session that holds it.
- Suspending, deleting or purging a database ends a migration of it that is under way, so no swap happens after that call returns. Two such calls at once take turns.
- Policy options `migration_timeout_ms` (60 seconds) and `max_migration_bytes` (1 MiB).
- `MarionetteDB.Error` has `details`, which names the file at fault when a migration is refused.
- Reconciler finding `:migration_leftover`, and telemetry event `[:marionettedb, :migrate, :stop]`.

### Changed

- Every session on a read-write account takes a server lock before its first statement, which costs one round trip. At most 64 such sessions per database can be open at once.
- Tenant SQL may not name the table `marionettedb_migrations`.
- MariaDB error 1412 (a table was replaced during a read transaction) is reported as `:conflict` instead of `:invalid_sql`.

### Fixed

- An export whose snapshot began after a migration had rebuilt its copy, but before the swap, could answer `:ok` with the old list of tables read from the new ones: without a table the migration added, and with rows or columns it changed. The export now notes the list of tables, their definitions and the record of applied migrations when it starts, checks them again as it reads, and fails with `:conflict` if any differ. It also fails if the tenant creates or renames a table while it runs. A migration that reaches its swap after the export's first read waits for the export, which is not disturbed.
- An export could answer `:ok` with a table's rows written as empty tuples, `() VALUES ()`, when another session's `RENAME TABLE` held that table while it waited for a third one. The export now waits for the table, and fails with `:conflict` if the server lists no columns for it.
- A statement past its time limit returns even when the server does not answer the request to stop it. The request gets `cancel_grace_ms`, and then the statement's connection is closed, which ends its session.

### Upgrading from 0.2

**In two steps. A write from a node still running 0.2 is not held during a migration and can be lost.**

1. Deploy this release to every node that shares the registry, with nothing calling `migrate/4`. Make sure no process of an older release is left, including workers and consoles.
2. Only then enable whatever calls `migrate/4`.

Roll back in reverse: stop the calls to `migrate/4` first. No registry migration and no new grants are needed. A tenant that already has its own table named `marionettedb_migrations` must rename it before the upgrade.

## 0.2.0 - 2026-12-10

### Added

- A read-only account per database, holding only `SELECT` on it and allowed `max_read_connections` connections at once (4 by default). `query/5` and `transaction/4` take `access: :read` to use it; `:write`, the read-write account, stays the default, and `describe/2` reads through the read-only account. Provisioning, verification, rotation, locking, purging and the reconciler cover both accounts. The read-only account is the database's name with `_ro` added and has its own derived password.
- Retry keys: `retry_key:` on `query/5` and `transaction/4`. The key and the result are stored in the tenant's database in the same transaction as the write, so repeating a call with the same key answers the first call's result instead of running it again. A recorded key is answered even when the database is over its quota. For a schema statement it is best effort. Keys live in a table named `marionettedb_retry_keys`, which tenant SQL may not name; they are kept for at least `retry_key_retention_ms` (24 hours) and results of at most `max_retry_result_bytes` (64 KiB) are stored.
- Limits per database: `max_database_bytes`, `max_tables` and `max_write_connections` on the registry record, given to `open/3` as `create: true, limits: [...]` or changed with `MarionetteDB.Admin.set_limits/3`. They override the policy's, which are now defaults. The reconciler resets an account whose connection limit differs from its record.
- `open/3` takes `name:` to choose the database's name on the server: the prefix, `-`, then lowercase letters and digits, 64 bytes at most. Names are never reused.
- `MarionetteDB.Admin.purge/2` drops a deleted database at once, and the policy option `auto_purge` (default true) stops the background worker purging, for applications that keep their own deletion clock.
- The host option `require_primary_keys` (default false) makes the start-up check require `innodb_force_primary_key = ON`.
- The host option `name_prefix` (default `vdb`) replaces the fixed `vdb` in names, the reconciler's scan and the admin SQL audit, so instances with different prefixes can share a server.
- Reconciler findings `:missing_read_account`, `:read_account_drift` and `:orphan_read_account`.

### Changed

- Every database now has two accounts. A database made by 0.1 gets its read-only account the first time it is read with `access: :read` (the refused login triggers the usual repair), or at the next reconciler run, which reports `:missing_read_account`. Nothing else is needed on the host.
- `MarionetteDB.Adapter.MariaDB` functions that create or change accounts take both accounts' secrets (`%{write: …, read: …}`) and an options map, and `execute/8` takes the account to use. `exists/2` also reports `read_account`. The registry callback `insert/2` may now return `{:error, :name_taken}`.
- `MarionetteDB.Admin` inventory entries include `limits`.

### Upgrading from 0.1

- **Registry.** The Ecto registry table needs three new nullable columns. Add a migration that calls `MarionetteDB.Registry.Ecto.Migration.upgrade_from_0_1/0`; it adds `max_database_bytes` (bigint), `max_tables` (integer) and `max_write_connections` (integer). A custom registry must store and return the same three fields, and return `{:error, :name_taken}` from `insert/2` when the physical name is already used by any record.
- **Grants.** None change for the default prefix. With another `name_prefix`, the provisioning and reader service accounts need their `vdb%` grants on `` `<prefix>%`.* `` instead.

## 0.1.0 - 2026-12-07

First release. For trying out, not for production.

- One MariaDB database and one restricted account per key, created on demand by `MarionetteDB.open/3`.
- `MarionetteDB.query/5`, `transaction/4` and `describe/2`: prepared statements only, one short-lived connection per request, deadlines with server-side cancellation, and results bounded by rows and bytes.
- A statement filter for what grants cannot block, fuzzed against the real server.
- Soft quotas on size and table count.
- Administration: inventory, schema inspection, read-only SQL across databases, suspend, resume, delete with a retention period, restore, export, and a reconciler.
- Tenant passwords derived from a master key, with rotation of one database's password and of the master key.
- Audit of every privileged read and operation.
- Verified TLS to the storage host by default.

Known limits:

- Requires MariaDB 12.3 and pins `myxql` to 0.9.0, because the adapter uses its low-level client.
- One storage host per instance.
- Every request logs in, which caps a host at roughly 2,000 to 3,000 requests per second.
- Tested with two gateway nodes in one process, not across machines.
