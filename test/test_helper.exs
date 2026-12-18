alias MarionetteDB.TestSupport

# The suite needs a real MariaDB: run test/support/db.sh first.
{:ok, _} =
  MarionetteDB.TestRepo.start_link(
    hostname: "localhost",
    ssl: [cacertfile: MarionetteDB.TestSupport.tls_file("ca.pem")],
    port: TestSupport.port(),
    username: "root",
    password: "test-root",
    database: "marionettedb_registry_test",
    pool_size: 5,
    log: false
  )

MarionetteDB.TestRepo.query!("DROP TABLE IF EXISTS marionettedb_databases")
MarionetteDB.TestRepo.query!("DROP TABLE IF EXISTS marionettedb_audit")
MarionetteDB.TestRepo.query!("DROP TABLE IF EXISTS schema_migrations")
Ecto.Migrator.up(MarionetteDB.TestRepo, 1, MarionetteDB.TestRepo.CreateRegistry, log: false)
Ecto.Migrator.up(MarionetteDB.TestRepo, 2, MarionetteDB.TestRepo.CreateAudit, log: false)
File.rm_rf!(TestSupport.export_dir())

{:ok, memory} = MarionetteDB.Registry.Memory.start_link()
{:ok, _} = MarionetteDB.Audit.Memory.start_link(name: VDB.TightAudit)

# Main instance: default policy, Ecto registry.
{:ok, _} =
  MarionetteDB.start_link(
    name: VDB.Test,
    registry: {MarionetteDB.Registry.Ecto, MarionetteDB.TestRepo},
    host: TestSupport.host_opts(),
    master_key: TestSupport.master_key(),
    audit: {MarionetteDB.Audit.Ecto, MarionetteDB.TestRepo},
    export_destinations: %{local: {MarionetteDB.Export.File, dir: TestSupport.export_dir()}},
    # Background work is driven explicitly by the tests.
    maintenance_interval_ms: nil
  )

# A second gateway node: the same registry, host and master key, its own cache.
# Its audit sink always fails.
{:ok, _} =
  MarionetteDB.start_link(
    name: VDB.Node2,
    registry: {MarionetteDB.Registry.Ecto, MarionetteDB.TestRepo},
    host: TestSupport.host_opts(),
    master_key: TestSupport.master_key(),
    audit: {MarionetteDB.TestSupport.FailingAudit, nil},
    maintenance_interval_ms: nil
  )

# Small soft quotas with the default action (restrict).
{:ok, quota_registry} = MarionetteDB.Registry.Memory.start_link()

{:ok, _} =
  MarionetteDB.start_link(
    name: VDB.Quota,
    registry: {MarionetteDB.Registry.Memory, quota_registry},
    host: TestSupport.host_opts(),
    master_key: TestSupport.master_key(),
    policy: [max_database_bytes: 2 * 1_048_576, max_allocated_bytes: 16 * 1_048_576, max_tables: 3],
    registry_ttl_ms: 200,
    maintenance_interval_ms: nil
  )

# Tight limits, to exercise deadlines and bounds quickly.
{:ok, _} =
  MarionetteDB.start_link(
    name: VDB.Tight,
    registry: {MarionetteDB.Registry.Memory, memory},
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
    audit: {MarionetteDB.Audit.Memory, VDB.TightAudit},
    maintenance_interval_ms: nil
  )

ExUnit.start(exclude: [:server_crash])
