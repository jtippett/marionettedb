defmodule MarionetteDB.QuotaTest do
  use ExUnit.Case, async: true

  import MarionetteDB.TestSupport
  alias MarionetteDB.{Admin, Context, Error, Filter}

  setup do
    ctx = Context.new(VDB.Quota, tenant_id: unique("tenant"))
    admin = Admin.Context.new(VDB.Quota, principal: "ops", capabilities: [:inventory])
    {:ok, db} = MarionetteDB.open(ctx, "db", create: true)
    %{ctx: ctx, admin: admin, db: db}
  end

  defp wait_until(fun, attempts \\ 150) do
    cond do
      fun.() -> :ok
      attempts == 0 -> flunk("condition was not met in time")
      true -> Process.sleep(200) && wait_until(fun, attempts - 1)
    end
  end

  test "growth is classified by what a statement can add" do
    for {sql, expected} <- [
          {"SELECT 1", :none},
          {"DELETE FROM t", :none},
          {"TRUNCATE TABLE t", :none},
          {"DROP TABLE t", :none},
          {"DROP INDEX i ON t", :none},
          {"SHOW TABLES", :none},
          {"WITH c AS (SELECT 1 AS id) SELECT * FROM c", :none},
          {"WITH c AS (SELECT 1 AS id) DELETE FROM t WHERE id IN (SELECT id FROM c)", :none},
          {"WITH c AS (SELECT 1 AS id) UPDATE t SET a = 1 WHERE id IN (SELECT id FROM c)", :data},
          {"with recursive c (n) as (select 1 union all select n + 1 from c where n < 5) update t set a = 2",
           :data},
          {"INSERT INTO t VALUES (1)", :data},
          {"/* x */ insert into t select * from u", :data},
          {"REPLACE INTO t VALUES (1)", :data},
          {"UPDATE t SET a = 1", :data},
          {"CREATE TABLE t (id INT)", :new_table},
          {"CREATE OR REPLACE TABLE t (id INT)", :new_table},
          {"CREATE UNIQUE INDEX i ON t (a)", :schema},
          {"ALTER TABLE t ADD COLUMN c TEXT", :alter},
          {"ALTER TABLE t FORCE", :alter},
          {"RENAME TABLE a TO b", :none}
        ] do
      assert Filter.growth(sql) == expected, sql
    end
  end

  test "a database over its size limit can be read and cleaned up but not grown", c do
    {:ok, _} = MarionetteDB.query(c.db, c.ctx, "CREATE TABLE logs (id INT PRIMARY KEY, body VARCHAR(600))")

    {:ok, _} =
      MarionetteDB.query(c.db, c.ctx, "INSERT INTO logs SELECT seq, REPEAT('x', 500) FROM seq_1_to_12000")

    # The server's size figures settle a moment after a bulk load.
    wait_until(fn ->
      match?({:ok, %{size_bytes: b}} when b > 2 * 1_048_576, Admin.stats(c.admin, c.db.id))
    end)

    assert {:ok, %{over_quota: [:size], restricted: true, state: :ready}} = Admin.get(c.admin, c.db.id)
    Process.sleep(250)

    assert {:error, %Error{category: :quota_exceeded, message: message}} =
             MarionetteDB.query(c.db, c.ctx, "INSERT INTO logs VALUES (99999, 'more')")

    assert message =~ "size limit" and message =~ "of 2.0 MiB" and message =~ "DELETE"

    for sql <- [
          "UPDATE logs SET body = 'y' WHERE id = 1",
          "REPLACE INTO logs VALUES (1, 'z')",
          "CREATE TABLE another (id INT)",
          "ALTER TABLE logs ADD COLUMN extra TEXT",
          "CREATE INDEX by_body ON logs (body(50))"
        ] do
      assert {:error, %Error{category: :quota_exceeded}} = MarionetteDB.query(c.db, c.ctx, sql), sql
    end

    assert {:error, %Error{category: :quota_exceeded}} =
             MarionetteDB.transaction(c.db, c.ctx, [
               {"DELETE FROM logs WHERE id = 1", []},
               {"INSERT INTO logs VALUES (1, 'back')", []}
             ])

    assert {:ok, %{rows: [[12_000]]}} = MarionetteDB.query(c.db, c.ctx, "SELECT COUNT(*) FROM logs")
    assert {:ok, %{tables: [_]}} = MarionetteDB.describe(c.db, c.ctx)

    # Cleaning up works, and writes come back by themselves once the freed space registers.
    assert {:ok, %{affected_rows: 11_000}} =
             MarionetteDB.query(c.db, c.ctx, "DELETE FROM logs WHERE id > 1000")

    wait_until(fn ->
      match?({:ok, _}, MarionetteDB.query(c.db, c.ctx, "INSERT INTO logs VALUES (99999, 'room again')"))
    end)

    assert {:ok, %{over_quota: [], restricted: false}} = Admin.get(c.admin, c.db.id)
    assert {:ok, _} = MarionetteDB.query(c.db, c.ctx, "UPDATE logs SET body = 'y' WHERE id = 1")
  end

  test "space that DELETE frees but the files keep is limited too", c do
    # Fill a table and empty it, three times over: almost nothing is in use,
    # but the files stay as large as they ever were.
    for t <- ~w(a b c) do
      {:ok, _} = MarionetteDB.query(c.db, c.ctx, "CREATE TABLE #{t} (id INT PRIMARY KEY, body VARCHAR(600))")

      {:ok, _} =
        MarionetteDB.query(c.db, c.ctx, "INSERT INTO #{t} SELECT seq, REPEAT('x', 500) FROM seq_1_to_12000")

      {:ok, _} = MarionetteDB.query(c.db, c.ctx, "DELETE FROM #{t}")
    end

    wait_until(fn ->
      match?(
        {:ok, %{size_bytes: used, allocated_bytes: held}} when used < 1_048_576 and held > 16 * 1_048_576,
        Admin.stats(c.admin, c.db.id)
      ) and match?({:ok, %{over_quota: [:allocated]}}, Admin.get(c.admin, c.db.id))
    end)

    Process.sleep(250)

    assert {:error, %Error{category: :quota_exceeded, message: message}} =
             MarionetteDB.query(c.db, c.ctx, "INSERT INTO a VALUES (1, 'more')")

    assert message =~ "file space limit" and message =~ "ALTER TABLE <name> FORCE"
    assert {:ok, _} = MarionetteDB.query(c.db, c.ctx, "SELECT COUNT(*) FROM a")

    # Rebuilding the tables gives the space back, and writes return by themselves.
    for t <- ~w(a b c), do: assert({:ok, _} = MarionetteDB.query(c.db, c.ctx, "ALTER TABLE #{t} FORCE"))

    wait_until(fn ->
      match?({:ok, _}, MarionetteDB.query(c.db, c.ctx, "INSERT INTO a VALUES (1, 'room again')"))
    end)

    assert {:ok, %{over_quota: []}} = Admin.get(c.admin, c.db.id)
  end

  test "a database over its table limit refuses new tables only", c do
    for t <- ~w(t1 t2 t3 t4), do: {:ok, _} = MarionetteDB.query(c.db, c.ctx, "CREATE TABLE #{t} (id INT)")
    assert {:ok, %{table_count: 4}} = Admin.stats(c.admin, c.db.id)
    Process.sleep(250)

    assert {:error, %Error{category: :quota_exceeded, message: message}} =
             MarionetteDB.query(c.db, c.ctx, "CREATE TABLE t5 (id INT)")

    assert message =~ "table limit (4 of 3)" and message =~ "Drop a table"
    assert {:ok, _} = MarionetteDB.query(c.db, c.ctx, "INSERT INTO t1 VALUES (1)")
    assert {:ok, _} = MarionetteDB.query(c.db, c.ctx, "ALTER TABLE t1 ADD COLUMN note TEXT")

    {:ok, _} = MarionetteDB.query(c.db, c.ctx, "DROP TABLE t4")
    {:ok, _} = MarionetteDB.query(c.db, c.ctx, "DROP TABLE t3")
    wait_until(fn -> match?({:ok, _}, MarionetteDB.query(c.db, c.ctx, "CREATE TABLE t5 (id INT)")) end)
  end
end
