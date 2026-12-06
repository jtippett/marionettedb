alias VirtualDB.TestSupport

# The suite needs a real MariaDB: run test/support/db.sh first.
{:ok, _} =
  VirtualDB.TestRepo.start_link(
    hostname: "localhost",
    ssl: [cacertfile: VirtualDB.TestSupport.tls_file("ca.pem")],
    port: 3307,
    username: "root",
    password: "test-root",
    database: "virtualdb_registry_test",
    pool_size: 5,
    log: false
  )

VirtualDB.TestRepo.query!("DROP TABLE IF EXISTS virtualdb_databases")
VirtualDB.TestRepo.query!("DROP TABLE IF EXISTS virtualdb_audit")
VirtualDB.TestRepo.query!("DROP TABLE IF EXISTS schema_migrations")
Ecto.Migrator.up(VirtualDB.TestRepo, 1, VirtualDB.TestRepo.CreateRegistry, log: false)
Ecto.Migrator.up(VirtualDB.TestRepo, 2, VirtualDB.TestRepo.CreateAudit, log: false)
File.rm_rf!(TestSupport.export_dir())

{:ok, memory} = VirtualDB.Registry.Memory.start_link()
{:ok, _} = VirtualDB.Audit.Memory.start_link(name: VDB.TightAudit)

# Main instance: default policy, Ecto registry.
{:ok, _} =
  VirtualDB.start_link(
    name: VDB.Test,
    registry: {VirtualDB.Registry.Ecto, VirtualDB.TestRepo},
    host: TestSupport.host_opts(),
    master_key: TestSupport.master_key(),
    audit: {VirtualDB.Audit.Ecto, VirtualDB.TestRepo},
    export_destinations: %{local: {VirtualDB.Export.File, dir: TestSupport.export_dir()}},
    # Background work is driven explicitly by the tests.
    maintenance_interval_ms: nil
  )

# A second gateway node: the same registry, host and master key, its own cache.
# Its audit sink always fails.
{:ok, _} =
  VirtualDB.start_link(
    name: VDB.Node2,
    registry: {VirtualDB.Registry.Ecto, VirtualDB.TestRepo},
    host: TestSupport.host_opts(),
    master_key: TestSupport.master_key(),
    audit: {VirtualDB.TestSupport.FailingAudit, nil},
    maintenance_interval_ms: nil
  )

# Small soft quotas with the default action (restrict).
{:ok, quota_registry} = VirtualDB.Registry.Memory.start_link()

{:ok, _} =
  VirtualDB.start_link(
    name: VDB.Quota,
    registry: {VirtualDB.Registry.Memory, quota_registry},
    host: TestSupport.host_opts(),
    master_key: TestSupport.master_key(),
    policy: [max_database_bytes: 2 * 1_048_576, max_allocated_bytes: 16 * 1_048_576, max_tables: 3],
    registry_ttl_ms: 200,
    maintenance_interval_ms: nil
  )

# Tight limits, to exercise deadlines and bounds quickly.
{:ok, _} =
  VirtualDB.start_link(
    name: VDB.Tight,
    registry: {VirtualDB.Registry.Memory, memory},
    host: TestSupport.host_opts(),
    master_key: TestSupport.master_key(),
    policy: [
      query_timeout_ms: 1_000,
      transaction_timeout_ms: 1_500,
      cancel_grace_ms: 1_000,
      busy_wait_ms: 300,
      max_rows: 100,
      max_result_bytes: 200_000,
      max_databases_per_tenant: 3,
      max_transaction_statements: 3,
      max_tables: 2,
      quota_action: :suspend,
      admin_query_timeout_ms: 1_000,
      admin_max_rows: 50
    ],
    audit: {VirtualDB.Audit.Memory, VDB.TightAudit},
    maintenance_interval_ms: nil
  )

ExUnit.start()
