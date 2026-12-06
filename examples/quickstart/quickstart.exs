# A tour of MarionetteDB against a throwaway server.
#
#     ./server.sh          # start MariaDB on 127.0.0.1:3308
#     elixir quickstart.exs
#     ./server.sh stop
#
# To explore by hand afterwards: iex quickstart.exs  (the instance stays up as Demo.VDB)
#
# Two shortcuts here are for a demo only: the registry is in memory, so it
# forgets its databases when the script ends, and the server's certificate is
# not verified. An application uses MarionetteDB.Registry.Ecto and verified TLS.

Mix.install([{:marionettedb, path: Path.expand("../..", __DIR__)}])

{:ok, registry} = MarionetteDB.Registry.Memory.start_link()

{:ok, _} =
  MarionetteDB.start_link(
    name: Demo.VDB,
    registry: {MarionetteDB.Registry.Memory, registry},
    master_key: "quickstart-master-key-never-use-this-one-0123456789",
    host: [
      id: "quickstart",
      hostname: "127.0.0.1",
      port: 3308,
      ssl: [verify: :verify_none],
      allow_insecure_tls: true,
      provisioner: [username: "vdb_prov", password: "prov-pw"],
      canceller: [username: "vdb_cancel", password: "cancel-pw"],
      reader: [username: "vdb_reader", password: "reader-pw"]
    ],
    policy: [query_timeout_ms: 2_000, max_rows: 100],
    export_destinations: %{tmp: {MarionetteDB.Export.File, dir: System.tmp_dir!()}}
  )

show = fn label, value -> IO.puts("\n== #{label}\n#{inspect(value, pretty: true, limit: 20)}") end

# ---- an agent's view: one private database per conversation thread --------

acme = MarionetteDB.Context.new(Demo.VDB, tenant_id: "acme")
{:ok, db} = MarionetteDB.open(acme, "thread-1", create: true)

{:ok, _} =
  MarionetteDB.query(db, acme, """
  CREATE TABLE memories (
    id BIGINT PRIMARY KEY AUTO_INCREMENT,
    topic VARCHAR(64) NOT NULL,
    content TEXT NOT NULL,
    created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
    INDEX (topic)
  )
  """)

{:ok, inserted} =
  MarionetteDB.query(db, acme, "INSERT INTO memories (topic, content) VALUES (?, ?), (?, ?)", [
    "coffee",
    "Prefers a flat white",
    "travel",
    "Flying to Lisbon in March"
  ])

show.("insert", Map.take(inserted, [:affected_rows, :last_insert_id]))

{:ok, result} = MarionetteDB.query(db, acme, "SELECT id, topic, content FROM memories WHERE topic = ?", ["coffee"])
show.("select", %{columns: result.columns, rows: result.rows})

{:ok, [_, _, count]} =
  MarionetteDB.transaction(db, acme, [
    {"INSERT INTO memories (topic, content) VALUES (?, ?)", ["coffee", "No sugar"]},
    {"UPDATE memories SET content = ? WHERE id = ?", ["Prefers an oat flat white", 1]},
    {"SELECT COUNT(*) FROM memories", []}
  ])

show.("transaction (all or nothing), row count", count.rows)

{:ok, schema} = MarionetteDB.describe(db, acme)
show.("describe", schema)

# ---- what the gateway refuses --------------------------------------------

refused = fn label, outcome ->
  {:error, error} = outcome
  IO.puts("\n== refused: #{label}\n#{error.category}: #{error.message}")
end

refused.("a session setting", MarionetteDB.query(db, acme, "SET SESSION sql_mode = ''"))
refused.("another database", MarionetteDB.query(db, acme, "SELECT * FROM mysql.global_priv"))
refused.("a statement that runs too long", MarionetteDB.query(db, acme, "SELECT SLEEP(10)"))

refused.(
  "a query over the 2 second deadline",
  MarionetteDB.query(db, acme, "SELECT COUNT(*) FROM seq_1_to_100000 a JOIN seq_1_to_100000 b ON a.seq <> b.seq")
)

{:ok, big} = MarionetteDB.query(db, acme, "SELECT seq FROM seq_1_to_100000")
show.("a large result is cut at max_rows", %{num_rows: big.num_rows, truncated: big.truncated})

# Another tenant using the same key gets a different database.
globex = MarionetteDB.Context.new(Demo.VDB, tenant_id: "globex")
{:ok, other} = MarionetteDB.open(globex, "thread-1", create: true)
refused.("a table that only acme has", MarionetteDB.query(other, globex, "SELECT * FROM memories"))
refused.("acme's handle in globex's hands", MarionetteDB.query(db, globex, "SELECT 1"))

# ---- an operator's view ---------------------------------------------------

admin =
  MarionetteDB.Admin.Context.new(Demo.VDB,
    principal: "you@example.com",
    capabilities: [:inventory, :read_content, :operate]
  )

{:ok, _} = MarionetteDB.Admin.stats(admin, db.id)
{:ok, %{databases: databases}} = MarionetteDB.Admin.list(admin)
show.("inventory", Enum.map(databases, &Map.take(&1, [:id, :tenant_id, :key, :state, :table_count, :size_bytes])))

{:ok, joined} =
  MarionetteDB.Admin.query(
    admin,
    "SELECT COUNT(*) AS memories, (SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = '{{b}}') AS globex_tables FROM {{a}}.memories",
    [],
    databases: %{"a" => db.id, "b" => other.id}
  )

show.("read-only admin SQL across two tenants", %{columns: joined.columns, rows: joined.rows})

{:ok, _} = MarionetteDB.Admin.suspend(admin, db.id)
refused.("anything while suspended", MarionetteDB.query(db, acme, "SELECT 1"))
{:ok, _} = MarionetteDB.Admin.resume(admin, db.id)

{:ok, _} = MarionetteDB.Admin.rotate_credentials(admin, db.id)
{:ok, after_rotation} = MarionetteDB.query(db, acme, "SELECT COUNT(*) FROM memories")
show.("still works after its password was rotated", after_rotation.rows)

{:ok, export} = MarionetteDB.Admin.export(admin, db.id, :tmp)
show.("export", export)

{:ok, _} = MarionetteDB.Admin.delete(admin, other.id, confirmation: "thread-1")
refused.("a deleted database", MarionetteDB.query(other, globex, "SELECT 1"))
{:ok, restored} = MarionetteDB.Admin.restore(admin, other.id)
show.("restored within the retention period, suspended until resumed", restored.state)

{:ok, findings} = MarionetteDB.Admin.reconcile(admin)
show.("reconciler findings (registry against server)", findings)

IO.puts("\nDone. The databases stay on the quickstart server until ./server.sh stop.")
