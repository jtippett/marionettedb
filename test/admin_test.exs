defmodule MarionetteDB.AdminTest do
  use ExUnit.Case, async: false

  import MarionetteDB.TestSupport
  alias MarionetteDB.{Admin, Context, Error, Instance, Stats}
  alias MarionetteDB.Adapter.MariaDB.Conn

  setup do
    tenant = unique("tenant")
    ctx = Context.new(VDB.Test, tenant_id: tenant)

    dbs =
      for key <- ~w(a b c) do
        {:ok, db} = MarionetteDB.open(ctx, key, create: true)

        {:ok, _} =
          MarionetteDB.query(db, ctx, "CREATE TABLE memories (id INT PRIMARY KEY, content VARCHAR(50))")

        {:ok, _} =
          MarionetteDB.query(db, ctx, "INSERT INTO memories VALUES (1, ?), (2, 'shared')", ["only-" <> key])

        db
      end

    admin =
      Admin.Context.new(VDB.Test, principal: "ops", capabilities: [:inventory, :read_content, :operate])

    %{ctx: ctx, tenant: tenant, dbs: dbs, admin: admin}
  end

  describe "inventory" do
    test "lists by tenant and state with cursor pagination", %{admin: admin, tenant: tenant, dbs: [a, b, c]} do
      assert {:ok, %{databases: all, next: nil}} = Admin.list(admin, tenant_id: tenant)
      assert Enum.sort(Enum.map(all, & &1.id)) == Enum.sort([a.id, b.id, c.id])
      assert Enum.sort(Enum.map(all, & &1.key)) == ~w(a b c)

      assert Enum.all?(
               all,
               &(&1.state == :ready and &1.tenant_id == tenant and is_struct(&1.created_at, DateTime))
             )

      assert {:ok, %{databases: [one, two], next: cursor}} = Admin.list(admin, tenant_id: tenant, limit: 2)

      assert {:ok, %{databases: [three], next: nil}} =
               Admin.list(admin, tenant_id: tenant, limit: 2, after: cursor)

      assert Enum.sort([one.id, two.id, three.id]) == Enum.sort([a.id, b.id, c.id])

      {:ok, _} = Admin.suspend(admin, b.id)
      assert {:ok, %{databases: [%{id: id}]}} = Admin.list(admin, tenant_id: tenant, state: :suspended)
      assert id == b.id

      {:ok, _} = Admin.delete(admin, c.id, confirmation: "c", retention_ms: 0)
      assert {:ok, %{databases: live}} = Admin.list(admin, tenant_id: tenant)
      assert length(live) == 2
      assert {:ok, %{databases: [%{id: gone}]}} = Admin.list(admin, tenant_id: tenant, state: :deleted)
      assert gone == c.id
    end

    test "physical names are shown only to those who may read content", %{dbs: [a | _], admin: admin} do
      viewer = Admin.Context.new(VDB.Test, principal: "viewer", capabilities: [:inventory])
      assert {:ok, entry} = Admin.get(viewer, a.id)
      refute Map.has_key?(entry, :physical_name)
      assert {:ok, %{physical_name: "vdb" <> _}} = Admin.get(admin, a.id)
      assert {:error, %Error{category: :not_found}} = Admin.get(admin, "nope")
    end

    test "sizes are measured on demand and in background batches", %{admin: admin, dbs: [a, b | _], ctx: ctx} do
      assert {:ok, %{table_count: nil, size_bytes: nil}} = Admin.get(admin, a.id)
      assert {:ok, %{table_count: 1, size_bytes: bytes, stats_at: %DateTime{}}} = Admin.stats(admin, a.id)
      assert bytes >= 16_384
      assert {:ok, %{table_count: 1, size_bytes: ^bytes, over_quota: []}} = Admin.get(admin, a.id)

      instance = Instance.fetch!(VDB.Test)
      {:ok, _} = MarionetteDB.query(b, ctx, "CREATE TABLE more (id INT)")
      assert Stats.collect(instance) >= 1
      assert {:ok, %{table_count: 2}} = Admin.get(admin, b.id)

      # Measured and not used since: not measured again.
      refute b.id in Enum.map(Instance.registry(instance, :stats_candidates, [100_000]), & &1.id)
    end
  end

  describe "soft quotas" do
    test "a database over its limit is reported, and suspended when the policy says so" do
      ctx = Context.new(VDB.Tight, tenant_id: unique("tenant"))
      admin = Admin.Context.new(VDB.Tight, principal: "ops", capabilities: [:inventory, :operate])
      {:ok, db} = MarionetteDB.open(ctx, "big", create: true)
      for t <- ~w(t1 t2 t3), do: {:ok, _} = MarionetteDB.query(db, ctx, "CREATE TABLE #{t} (id INT)")

      assert {:ok, %{table_count: 3}} = Admin.stats(admin, db.id)
      assert {:ok, %{state: :suspended, over_quota: [:tables], note: note}} = Admin.get(admin, db.id)
      assert note =~ "over the tables limit"
      assert {:error, %Error{category: :forbidden}} = MarionetteDB.query(db, ctx, "SELECT 1")

      assert Enum.any?(
               MarionetteDB.Audit.Memory.entries(VDB.TightAudit),
               &(&1.action == :quota_suspend and &1.principal == "system" and &1.database_ids == [db.id])
             )
    end
  end

  describe "inspection" do
    test "describe shows the schema, including while the database is suspended", %{admin: admin, dbs: [a | _]} do
      {:ok, _} = Admin.suspend(admin, a.id)

      assert {:ok, %{dialect: "MariaDB", tables: [%{name: "memories", columns: columns, indexes: indexes}]}} =
               Admin.describe(admin, a.id)

      assert Enum.map(columns, & &1.name) == ~w(id content)
      assert [%{name: "PRIMARY", unique: true, columns: ["id"]}] = indexes
    end
  end

  describe "read-only SQL" do
    test "joins across tenant databases by id", %{admin: admin, dbs: [a, b, _c]} do
      sql = """
      SELECT x.content, y.content FROM {{left}}.memories x
      JOIN {{right}}.memories y ON y.id = x.id ORDER BY x.id
      """

      assert {:ok, %{rows: [["only-a", "only-b"], ["shared", "shared"]], columns: ["content", "content"]}} =
               Admin.query(admin, sql, [], databases: %{"left" => a.id, "right" => b.id})

      assert {:ok, %{rows: [["only-a"]]}} =
               Admin.query(admin, "SELECT content FROM memories WHERE id = ?", [1], database: a.id)

      assert {:error, %Error{category: :invalid_sql, message: message}} =
               Admin.query(admin, "SELECT * FROM {{nope}}.memories", [], databases: %{"left" => a.id})

      assert message =~ "{{nope}}"

      assert {:error, %Error{category: :not_found}} =
               Admin.query(admin, "SELECT * FROM {{x}}.memories", [], databases: %{"x" => "missing"})
    end

    test "placeholders are only replaced in SQL proper", %{admin: admin, dbs: [a | _]} do
      sql = "SELECT '{{db}}', `content` AS `{{db}}`, COUNT(*) /* {{db}} */ FROM {{db}}.memories -- {{db}}"

      assert {:ok, %{rows: [["{{db}}", _, 2]], columns: ["{{db}}", "{{db}}", _]}} =
               Admin.query(admin, sql, [], databases: %{"db" => a.id})

      # A placeholder inside a literal is text, so it needs no database.
      assert {:ok, %{rows: [["{{other}}"]]}} = Admin.query(admin, "SELECT '{{other}}'")
    end

    test "parameters are checked, and a database named directly is still audited", %{
      admin: admin,
      dbs: [a, b | _]
    } do
      assert {:error, %Error{category: :invalid_sql}} =
               Admin.query(admin, "SELECT content FROM memories WHERE id = ?", [self()], database: a.id)

      name = record(VDB.Test, b).physical_name

      assert {:ok, %{rows: [["only-b"]]}} =
               Admin.query(admin, "SELECT content FROM #{name}.memories WHERE id = 1", [], database: a.id)

      ids = Enum.join(Enum.sort([a.id, b.id]), ",")

      assert %{rows: [[n]]} =
               MarionetteDB.TestRepo.query!(
                 "SELECT COUNT(*) FROM marionettedb_audit WHERE action = 'query' AND (database_ids = ? OR database_ids = ?)",
                 [ids, Enum.join(Enum.reverse(Enum.sort([a.id, b.id])), ",")]
               )

      assert n >= 2
    end

    test "cannot modify anything", %{admin: admin, dbs: [a | _], ctx: ctx} do
      for sql <- [
            "DELETE FROM {{a}}.memories",
            "UPDATE {{a}}.memories SET content = 'x'",
            "DROP TABLE {{a}}.memories",
            "WITH c AS (SELECT 1 AS id) DELETE FROM {{a}}.memories WHERE id IN (SELECT id FROM c)",
            "SELECT 1; DELETE FROM {{a}}.memories",
            "SET GLOBAL max_connections = 1"
          ] do
        assert {:error, %Error{category: :unsupported_sql}} =
                 Admin.query(admin, sql, [], databases: %{"a" => a.id}),
               sql
      end

      # The filter is not what makes it read-only: the reader account itself cannot write or see the mysql schema.
      host = MarionetteDB.Host.new(host_opts())
      name = record(VDB.Test, a).physical_name
      {:ok, conn} = Conn.connect(host, "vdb_reader", "reader-pw", nil)

      for {sql, codes} <- [
            {"DELETE FROM `#{name}`.memories", [1142]},
            {"DROP TABLE `#{name}`.memories", [1142]},
            {"CREATE TABLE `#{name}`.x (id INT)", [1142]},
            {"SELECT * FROM mysql.global_priv", [1142, 1044]},
            {"SELECT * FROM marionettedb_registry_test.marionettedb_databases", [1142, 1044]}
          ] do
        assert {:error, {:engine, code, _}} = Conn.command(conn, sql), sql
        assert code in codes, "#{sql} failed with #{code}"
      end

      Conn.close(conn)
      assert {:ok, %{rows: [[2]]}} = MarionetteDB.query(a, ctx, "SELECT COUNT(*) FROM memories")
    end

    test "is bounded in rows and time" do
      ctx = Context.new(VDB.Tight, tenant_id: unique("tenant"))
      admin = Admin.Context.new(VDB.Tight, principal: "ops", capabilities: [:read_content])
      {:ok, db} = MarionetteDB.open(ctx, "x", create: true)

      assert {:ok, %{num_rows: 50, truncated: true}} =
               Admin.query(admin, "SELECT seq FROM seq_1_to_100000", [], database: db.id)

      slow = "SELECT COUNT(*) FROM seq_1_to_100000 a JOIN seq_1_to_100000 b ON a.seq <> b.seq"
      started = System.monotonic_time(:millisecond)
      assert {:error, %Error{category: :timeout}} = Admin.query(admin, slow, [], database: db.id)
      assert System.monotonic_time(:millisecond) - started < 3_500

      entries = Enum.filter(MarionetteDB.Audit.Memory.entries(VDB.TightAudit), &(&1.database_ids == [db.id]))

      assert [
               %{outcome: :attempt, detail: "sql:" <> _},
               %{outcome: :ok},
               %{outcome: :attempt},
               %{outcome: :timeout}
             ] =
               Enum.map(entries, &Map.take(&1, [:outcome, :detail]))

      refute inspect(entries) =~ "seq_1_to"
    end
  end
end
