# Changelog

All notable changes to this project are documented here. The format is based on
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project
adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Fixed

- A statement with a large result could put tens of megabytes in memory on Linux before the result limit applied, because the TLS layer read ahead of the gateway. Each read from the socket is now capped at 64 KiB.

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
