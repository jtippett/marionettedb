# Changelog

All notable changes to this project are documented here. The format is based on
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project
adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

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
