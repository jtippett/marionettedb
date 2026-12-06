alias VirtualDB.TestSupport

# The suite needs a real MariaDB: run test/support/db.sh first.
{:ok, _} =
  VirtualDB.TestRepo.start_link(
    hostname: "127.0.0.1",
    port: 3307,
    username: "root",
    password: "test-root",
    database: "virtualdb_registry_test",
    pool_size: 5,
    log: false
  )

VirtualDB.TestRepo.query!("DROP TABLE IF EXISTS virtualdb_databases")
VirtualDB.TestRepo.query!("DROP TABLE IF EXISTS schema_migrations")
Ecto.Migrator.up(VirtualDB.TestRepo, 1, VirtualDB.TestRepo.CreateRegistry, log: false)

{:ok, memory} = VirtualDB.Registry.Memory.start_link()

# Main instance: default policy, Ecto registry.
{:ok, _} =
  VirtualDB.start_link(
    name: VDB.Test,
    registry: {VirtualDB.Registry.Ecto, VirtualDB.TestRepo},
    host: TestSupport.host_opts(),
    master_key: TestSupport.master_key()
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
      max_transaction_statements: 3
    ]
  )

ExUnit.start()
