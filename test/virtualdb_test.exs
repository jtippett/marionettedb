defmodule VirtualDBTest do
  use ExUnit.Case, async: true

  import VirtualDB.TestSupport
  alias VirtualDB.{Context, Error, Result}

  setup do
    ctx = Context.new(VDB.Test, tenant_id: unique("tenant"))
    {:ok, db} = VirtualDB.open(ctx, "thread-1", create: true)
    %{ctx: ctx, db: db}
  end

  describe "open/3" do
    test "creates once and finds the same database afterwards", %{ctx: ctx, db: db} do
      assert {:ok, ^db} = VirtualDB.open(ctx, "thread-1")
      assert {:ok, ^db} = VirtualDB.open(ctx, "thread-1", create: true)
      assert {:error, %Error{category: :not_found}} = VirtualDB.open(ctx, "missing")
    end

    test "the same key under another tenant is a different database", %{ctx: ctx, db: db} do
      other = Context.new(VDB.Test, tenant_id: unique("tenant"))
      assert {:error, %Error{category: :not_found}} = VirtualDB.open(other, "thread-1")
      {:ok, theirs} = VirtualDB.open(other, "thread-1", create: true)
      assert theirs.id != db.id
      {:ok, _} = VirtualDB.query(db, ctx, "CREATE TABLE mine (id INT)")

      assert {:error, %Error{category: :invalid_sql, code: 1146}} =
               VirtualDB.query(theirs, other, "SELECT * FROM mine")
    end

    test "concurrent creation of one key converges on one database" do
      ctx = Context.new(VDB.Test, tenant_id: unique("tenant"))

      ids =
        1..12
        |> Task.async_stream(fn _ -> VirtualDB.open(ctx, "shared", create: true) end,
          max_concurrency: 12,
          timeout: 30_000
        )
        |> Enum.map(fn {:ok, {:ok, db}} -> db.id end)

      assert length(Enum.uniq(ids)) == 1
      name = record(VDB.Test, %{id: hd(ids)}).physical_name

      assert %{rows: [[1]]} =
               root!("SELECT COUNT(*) FROM information_schema.schemata WHERE schema_name = '#{name}'")

      assert %{rows: [[1]]} = root!("SELECT COUNT(*) FROM mysql.user WHERE user = '#{name}'")
    end

    test "tenant ids and keys differing only in case are different databases" do
      base = unique("Tenant")
      upper = Context.new(VDB.Test, tenant_id: String.upcase(base))
      lower = Context.new(VDB.Test, tenant_id: String.downcase(base))

      assert {:ok, a} = VirtualDB.open(upper, "Thread", create: true)
      assert {:ok, b} = VirtualDB.open(lower, "Thread", create: true)
      assert {:ok, c} = VirtualDB.open(lower, "thread", create: true)
      assert length(Enum.uniq([a.id, b.id, c.id])) == 3
      assert {:ok, %{id: id}} = VirtualDB.open(upper, "Thread")
      assert id == a.id
      assert {:error, %Error{category: :not_found}} = VirtualDB.open(upper, "thread")
    end

    test "a creation that died part-way is finished by the next caller" do
      ctx = Context.new(VDB.Test, tenant_id: unique("tenant"))
      instance = VirtualDB.Instance.fetch!(VDB.Test)

      # What a worker that crashed after reserving the record leaves behind.
      stalled = %VirtualDB.Registry.Record{
        id: Base.encode16(:crypto.strong_rand_bytes(16), case: :lower),
        tenant_id: ctx.tenant_id,
        external_key: "stalled",
        host_id: instance.host.id,
        key_id: instance.key_id,
        physical_name: VirtualDB.Credentials.new_physical_name(),
        created_at: DateTime.add(DateTime.utc_now(), -60, :second)
      }

      {:ok, _} = VirtualDB.Instance.registry(instance, :insert, [stalled])

      assert {:error, %Error{category: :unavailable}} = VirtualDB.open(ctx, "stalled")
      # Still cached as "being created" here; open/3 must look again and take over.
      assert {:ok, db} = VirtualDB.open(ctx, "stalled", create: true)
      assert db.id == stalled.id
      assert {:ok, _} = VirtualDB.query(db, ctx, "CREATE TABLE t (id INT)")
    end

    test "a context limited to some keys cannot open or create others", %{ctx: ctx} do
      limited = Context.new(VDB.Test, tenant_id: ctx.tenant_id, databases: ["thread-1"], can_create: false)
      assert {:ok, _} = VirtualDB.open(limited, "thread-1")
      assert {:error, %Error{category: :forbidden}} = VirtualDB.open(limited, "thread-2", create: true)
      only = Context.new(VDB.Test, tenant_id: ctx.tenant_id, can_create: false)
      assert {:error, %Error{category: :forbidden}} = VirtualDB.open(only, "thread-9", create: true)
    end
  end

  describe "query/5" do
    test "ordinary DDL and DML with bound parameters", %{ctx: ctx, db: db} do
      assert {:ok, %Result{rows: nil}} =
               VirtualDB.query(db, ctx, """
               CREATE TABLE memories (
                 id BIGINT PRIMARY KEY AUTO_INCREMENT,
                 content TEXT NOT NULL,
                 score DECIMAL(10,2),
                 created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
               ) ENGINE=InnoDB
               """)

      assert {:ok, %Result{affected_rows: 1, last_insert_id: 1}} =
               VirtualDB.query(db, ctx, "INSERT INTO memories (content, score) VALUES (?, ?)", [
                 "first",
                 Decimal.new("1.50")
               ])

      assert {:ok, %Result{affected_rows: 2}} =
               VirtualDB.query(db, ctx, "INSERT INTO memories (content) VALUES (?), (?)", [
                 "second",
                 "it's; -- a 'tricky' /* value */"
               ])

      assert {:ok, %Result{columns: ["id", "content", "score"], rows: rows, num_rows: 3, truncated: false}} =
               VirtualDB.query(db, ctx, "SELECT id, content, score FROM memories ORDER BY id LIMIT ?", [100])

      assert [[1, "first", score], [2, "second", nil], [3, "it's; -- a 'tricky' /* value */", nil]] = rows
      assert Decimal.equal?(score, Decimal.new("1.50"))

      assert {:ok, _} = VirtualDB.query(db, ctx, "ALTER TABLE memories ADD COLUMN tag VARCHAR(20)")
      assert {:ok, _} = VirtualDB.query(db, ctx, "CREATE INDEX memories_tag ON memories (tag)")
      assert {:ok, %Result{affected_rows: 3}} = VirtualDB.query(db, ctx, "UPDATE memories SET tag = ?", ["x"])

      assert {:ok, %Result{rows: [[3]]}} =
               VirtualDB.query(
                 db,
                 ctx,
                 "WITH t AS (SELECT * FROM memories WHERE tag = ?) SELECT COUNT(*) FROM t",
                 ["x"]
               )

      assert {:ok, %Result{rows: [["memories"]]}} = VirtualDB.query(db, ctx, "SHOW TABLES")

      assert {:ok, %Result{affected_rows: 1}} =
               VirtualDB.query(db, ctx, "DELETE FROM memories WHERE id = ?", [1])

      assert {:ok, _} = VirtualDB.query(db, ctx, "DROP TABLE memories")
    end

    test "foreign keys work inside the database", %{ctx: ctx, db: db} do
      {:ok, _} = VirtualDB.query(db, ctx, "CREATE TABLE p (id INT PRIMARY KEY)")

      {:ok, _} =
        VirtualDB.query(
          db,
          ctx,
          "CREATE TABLE c (id INT PRIMARY KEY, p_id INT, FOREIGN KEY (p_id) REFERENCES p(id))"
        )

      assert {:error, %Error{category: :invalid_sql, code: 1452}} =
               VirtualDB.query(db, ctx, "INSERT INTO c VALUES (1, 99)")
    end

    test "SQL mistakes come back with a useful, sanitized message", %{ctx: ctx, db: db} do
      physical = record(VDB.Test, db).physical_name

      assert {:error, %Error{category: :invalid_sql, code: 1064, message: m1}} =
               VirtualDB.query(db, ctx, "SELECT FROM WHERE")

      assert m1 =~ "syntax"

      assert {:error, %Error{category: :invalid_sql, code: 1146, message: m2}} =
               VirtualDB.query(db, ctx, "SELECT * FROM nope")

      assert m2 =~ "nope"
      refute m2 =~ physical

      assert {:error, %Error{category: :forbidden, message: m3}} =
               VirtualDB.query(db, ctx, "SELECT * FROM mysql.user")

      refute m3 =~ physical
      assert {:error, %Error{category: :invalid_sql, message: m4}} = VirtualDB.query(db, ctx, "SELECT ?", [])
      assert m4 =~ "placeholders"
    end

    test "unsupported statements are refused before reaching the server", %{ctx: ctx, db: db} do
      for sql <- [
            "SET SESSION max_statement_time = 0",
            "SELECT 1; SELECT 2",
            "DROP DATABASE x",
            "/*!50000 SELECT 1 */",
            "CREATE TABLE t (id INT) DATA DIRECTORY='/tmp'",
            "SELECT GET_LOCK('a', 1)",
            "XA START 'x'",
            "SHOW GLOBAL STATUS",
            "USE mysql"
          ] do
        assert {:error, %Error{category: :unsupported_sql}} = VirtualDB.query(db, ctx, sql), sql
      end

      assert {:error, %Error{category: :invalid_sql}} = VirtualDB.query(db, ctx, "SELECT ?", [%{a: 1}])

      assert {:error, %Error{category: :unsupported_sql}} =
               VirtualDB.query(db, ctx, String.duplicate("SELECT 1 ", 10_000))
    end

    test "a handle is not authorization", %{ctx: ctx, db: db} do
      stranger = Context.new(VDB.Test, tenant_id: unique("tenant"))
      assert {:error, %Error{category: :not_found}} = VirtualDB.query(db, stranger, "SELECT 1")
      narrowed = Context.new(VDB.Test, tenant_id: ctx.tenant_id, databases: ["something-else"])
      assert {:error, %Error{category: :forbidden}} = VirtualDB.query(db, narrowed, "SELECT 1")
      forged = %{db | id: "00000000000000000000000000000000"}
      assert {:error, %Error{category: :not_found}} = VirtualDB.query(forged, ctx, "SELECT 1")
    end

    test "nothing carries over between calls", %{ctx: ctx, db: db} do
      {:ok, _} = VirtualDB.query(db, ctx, "SELECT @leftover := 42")
      assert {:ok, %Result{rows: [[nil]]}} = VirtualDB.query(db, ctx, "SELECT @leftover")
    end
  end

  describe "transaction/4" do
    setup %{ctx: ctx, db: db} do
      {:ok, _} = VirtualDB.query(db, ctx, "CREATE TABLE acct (id INT PRIMARY KEY, bal INT NOT NULL)")
      {:ok, _} = VirtualDB.query(db, ctx, "INSERT INTO acct VALUES (1, 100), (2, 0)")
      :ok
    end

    test "commits all statements together", %{ctx: ctx, db: db} do
      assert {:ok, [%Result{affected_rows: 1}, %Result{affected_rows: 1}, %Result{rows: [[1, 60], [2, 40]]}]} =
               VirtualDB.transaction(db, ctx, [
                 {"UPDATE acct SET bal = bal - ? WHERE id = 1", [40]},
                 {"UPDATE acct SET bal = bal + ? WHERE id = 2", [40]},
                 {"SELECT id, bal FROM acct ORDER BY id", []}
               ])
    end

    test "any failure rolls everything back and says which statement failed", %{ctx: ctx, db: db} do
      assert {:error, %Error{category: :invalid_sql, message: message}} =
               VirtualDB.transaction(db, ctx, [
                 {"UPDATE acct SET bal = bal - 40 WHERE id = 1", []},
                 {"INSERT INTO acct VALUES (1, 5)", []}
               ])

      assert message =~ "statement 2 failed and the transaction was rolled back"
      assert {:ok, %Result{rows: [[100]]}} = VirtualDB.query(db, ctx, "SELECT bal FROM acct WHERE id = 1")
    end

    test "DDL, empty lists and malformed entries are refused", %{ctx: ctx, db: db} do
      assert {:error, %Error{category: :unsupported_sql}} =
               VirtualDB.transaction(db, ctx, [{"CREATE TABLE x (id INT)", []}])

      assert {:error, %Error{category: :unsupported_sql}} = VirtualDB.transaction(db, ctx, [{"COMMIT", []}])
      assert {:error, %Error{category: :invalid_sql}} = VirtualDB.transaction(db, ctx, [])
      assert {:error, %Error{category: :invalid_sql}} = VirtualDB.transaction(db, ctx, ["SELECT 1"])
    end
  end

  describe "describe/2" do
    test "returns tables, columns, indexes and the dialect", %{ctx: ctx, db: db} do
      {:ok, _} =
        VirtualDB.query(
          db,
          ctx,
          "CREATE TABLE notes (id INT PRIMARY KEY, title VARCHAR(50) NOT NULL, body TEXT, UNIQUE KEY by_title (title))"
        )

      assert {:ok, %{dialect: "MariaDB", version: version, tables: [table]}} = VirtualDB.describe(db, ctx)
      assert version =~ "12.3"
      assert table.name == "notes"

      assert [
               %{name: "id", type: "int(11)", nullable: false, key: "PRI"},
               %{name: "title", nullable: false},
               %{name: "body", nullable: true}
             ] = table.columns

      assert %{name: "by_title", unique: true, columns: ["title"]} in table.indexes
    end
  end

  describe "self-inflicted damage is repaired" do
    test "after the tenant drops its own database", %{ctx: ctx, db: db} do
      name = record(VDB.Test, db).physical_name
      assert {:ok, _} = direct_sql(VDB.Test, db, "DROP DATABASE `#{name}`")
      assert {:ok, %Result{rows: [[1]]}} = VirtualDB.query(db, ctx, "SELECT 1")
      assert {:ok, _} = VirtualDB.query(db, ctx, "CREATE TABLE back (id INT)")
    end

    test "after the tenant changes its own password", %{ctx: ctx, db: db} do
      {:ok, _} = VirtualDB.query(db, ctx, "CREATE TABLE keep (id INT)")
      assert {:ok, _} = direct_sql(VDB.Test, db, "SET PASSWORD = PASSWORD('hijacked')")
      assert {:ok, %Result{rows: [["keep"]]}} = VirtualDB.query(db, ctx, "SHOW TABLES")
    end
  end

  test "access times reach the registry in batches, not per query", %{ctx: ctx, db: db} do
    assert record(VDB.Test, db).last_access_at == nil
    {:ok, _} = VirtualDB.query(db, ctx, "SELECT 1")
    assert record(VDB.Test, db).last_access_at == nil
    :ok = VirtualDB.AccessTracker.flush(VirtualDB.Instance.fetch!(VDB.Test))
    assert %DateTime{} = record(VDB.Test, db).last_access_at
  end
end
