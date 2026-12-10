defmodule MarionetteDB.RetryKeyTest do
  use ExUnit.Case, async: false

  import MarionetteDB.TestSupport
  alias MarionetteDB.{Admin, Context, Error, Result}

  @table "marionettedb_retry_keys"

  setup do
    ctx = Context.new(VDB.Test, tenant_id: unique("tenant"))
    {:ok, db} = MarionetteDB.open(ctx, "main", create: true)
    {:ok, _} = MarionetteDB.query(db, ctx, "CREATE TABLE k (id BIGINT PRIMARY KEY AUTO_INCREMENT, n BIGINT)")
    %{ctx: ctx, db: db, name: record(VDB.Test, db).physical_name}
  end

  defp count(c, n) do
    {:ok, %{rows: [[count]]}} = MarionetteDB.query(c.db, c.ctx, "SELECT COUNT(*) FROM k WHERE n = ?", [n])
    count
  end

  defp write(c, n, key) do
    MarionetteDB.transaction(
      c.db,
      c.ctx,
      [{"INSERT INTO k (n) VALUES (?)", [n]}, {"SELECT id FROM k WHERE n = ?", [n]}],
      retry_key: key
    )
  end

  test "a repeated transaction answers the first result and runs nothing", c do
    assert {:ok, [%Result{affected_rows: 1, last_insert_id: id}, %Result{rows: [[id]]}] = first} =
             write(c, 1, "key-1")

    assert {:ok, ^first} = write(c, 1, "key-1")
    assert {:ok, ^first} = write(c, 1, "key-1")
    assert count(c, 1) == 1

    # A different key is a different write.
    assert {:ok, [%Result{last_insert_id: other} | _]} = write(c, 1, "key-2")
    refute other == id
    assert count(c, 1) == 2
  end

  test "a single write under a key", c do
    insert = fn -> MarionetteDB.query(c.db, c.ctx, "INSERT INTO k (n) VALUES (?)", [5], retry_key: "one") end
    assert {:ok, %Result{affected_rows: 1} = first} = insert.()
    assert {:ok, ^first} = insert.()
    assert count(c, 5) == 1
  end

  test "a key used for a different request is refused", c do
    {:ok, _} = write(c, 1, "same")
    assert {:error, %Error{category: :conflict}} = write(c, 2, "same")

    assert {:error, %Error{category: :conflict}} =
             MarionetteDB.query(c.db, c.ctx, "INSERT INTO k (n) VALUES (?)", [1], retry_key: "same")

    assert count(c, 2) == 0
  end

  test "a failed write records no key, so the repeat runs again", c do
    {:ok, _} = MarionetteDB.query(c.db, c.ctx, "INSERT INTO k (id, n) VALUES (100, 0)")
    failing = [{"INSERT INTO k (n) VALUES (?)", [7]}, {"INSERT INTO k (id, n) VALUES (100, 7)", []}]

    assert {:error, %Error{code: 1062}} = MarionetteDB.transaction(c.db, c.ctx, failing, retry_key: "f")
    assert count(c, 7) == 0
    {:ok, _} = MarionetteDB.query(c.db, c.ctx, "DELETE FROM k WHERE id = 100")
    assert {:ok, _} = MarionetteDB.transaction(c.db, c.ctx, failing, retry_key: "f")
    assert count(c, 7) == 2
  end

  test "a schema statement under a key is recorded just after it runs", c do
    create = fn ->
      MarionetteDB.query(c.db, c.ctx, "CREATE TABLE made (id INT PRIMARY KEY)", [], retry_key: "ddl")
    end

    assert {:ok, first} = create.()
    # Run again, it would fail: the table exists. The stored answer comes back instead.
    assert {:ok, ^first} = create.()
  end

  test "a second call with the key waits for the first and then answers its result", c do
    ctx = c.ctx
    {:ok, db} = MarionetteDB.open(ctx, "two", create: true, limits: [max_write_connections: 2])
    {:ok, _} = MarionetteDB.query(db, ctx, "CREATE TABLE k (id BIGINT PRIMARY KEY AUTO_INCREMENT, n BIGINT)")

    slow = [
      {"INSERT INTO k (n) VALUES (?)", [1]},
      {"SELECT COUNT(*) FROM seq_1_to_3000 a JOIN seq_1_to_3000 b ON a.seq <> b.seq", []}
    ]

    [a, b] =
      for delay <- [0, 150] do
        Task.async(fn ->
          Process.sleep(delay)
          MarionetteDB.transaction(db, ctx, slow, retry_key: "twin", timeout: 15_000)
        end)
      end
      |> Task.await_many(30_000)

    assert {:ok, _} = a
    assert a == b
    assert {:ok, %{rows: [[1]]}} = MarionetteDB.query(db, ctx, "SELECT COUNT(*) FROM k")
  end

  test "keys and options are checked", c do
    for key <- ["", String.duplicate("x", 129), 12] do
      assert {:error, %Error{category: :invalid_sql}} = write(c, 1, key)
    end

    assert {:error, %Error{category: :invalid_sql}} =
             MarionetteDB.query(c.db, c.ctx, "SELECT 1", [], retry_key: "r", access: :read)

    assert count(c, 1) == 0
  end

  test "tenant SQL cannot name the key table, and describe and stats leave it out", c do
    {:ok, _} = write(c, 1, "k1")

    for sql <- [
          "SELECT * FROM #{@table}",
          "SELECT * FROM `#{String.upcase(@table)}`",
          "DELETE FROM #{c.name}.#{@table}",
          "DROP TABLE #{@table}",
          "TRUNCATE #{@table}",
          "UPDATE `#{@table}` SET result = NULL"
        ] do
      assert {:error, %Error{category: :unsupported_sql}} = MarionetteDB.query(c.db, c.ctx, sql), sql
    end

    # Mentioning it in a string is fine.
    assert {:ok, _} = MarionetteDB.query(c.db, c.ctx, "SELECT '#{@table}'")

    assert {:ok, %{tables: [%{name: "k"}]}} = MarionetteDB.describe(c.db, c.ctx)
    admin = Admin.Context.new(VDB.Test, principal: "ops", capabilities: [:inventory])
    assert {:ok, %{table_count: 1}} = Admin.stats(admin, c.db.id)
  end

  test "a dropped key table is made again on the next keyed write, and its keys are forgotten", c do
    {:ok, _} = write(c, 1, "k1")
    root!("DROP TABLE `#{c.name}`.`#{@table}`")
    assert {:ok, _} = write(c, 1, "k1")
    assert count(c, 1) == 2
    assert {:ok, _} = write(c, 1, "k1")
    assert count(c, 1) == 2
  end

  test "a stored result that was altered is never decoded", c do
    {:ok, _} = write(c, 1, "k1")
    root!("UPDATE `#{c.name}`.`#{@table}` SET result = CONCAT(result, 'x')")
    assert {:error, %Error{category: :internal_error}} = write(c, 1, "k1")

    {:ok, _} = write(c, 2, "k2")
    root!("UPDATE `#{c.name}`.`#{@table}` SET request_hash = REPEAT('a', 32) WHERE retry_key = 'k2'")
    assert {:error, %Error{category: :conflict}} = write(c, 2, "k2")
    assert count(c, 1) == 1 and count(c, 2) == 1
  end

  describe "with a short retention and a small result limit" do
    setup do
      registry = start_supervised!(MarionetteDB.Registry.Memory)

      start_supervised!(
        {MarionetteDB,
         name: VDB.RetryShort,
         registry: {MarionetteDB.Registry.Memory, registry},
         host: host_opts(),
         master_key: master_key(),
         policy: [retry_key_retention_ms: 1_000, max_retry_result_bytes: 600],
         maintenance_interval_ms: nil,
         check_host: false}
      )

      ctx = Context.new(VDB.RetryShort, tenant_id: unique("tenant"))
      {:ok, db} = MarionetteDB.open(ctx, "main", create: true)

      {:ok, _} =
        MarionetteDB.query(db, ctx, "CREATE TABLE k (id BIGINT PRIMARY KEY AUTO_INCREMENT, n BIGINT)")

      %{ctx: ctx, db: db, name: record(VDB.RetryShort, db).physical_name}
    end

    test "old keys are pruned by a later keyed write, and a repeat then runs again", c do
      {:ok, _} = write(c, 1, "old")
      Process.sleep(2_100)
      {:ok, _} = write(c, 2, "new")
      assert %{rows: [["new"]]} = root!("SELECT retry_key FROM `#{c.name}`.`#{@table}`")
      {:ok, _} = write(c, 1, "old")
      assert count(c, 1) == 2
    end

    test "a result too large to store rolls the write back", c do
      big = [{"INSERT INTO k (n) VALUES (?)", [3]}, {"SELECT RANDOM_BYTES(1024)", []}]

      assert {:error, %Error{category: :quota_exceeded}} =
               MarionetteDB.transaction(c.db, c.ctx, big, retry_key: "big")

      assert count(c, 3) == 0
      assert {:ok, _} = MarionetteDB.transaction(c.db, c.ctx, big)
      assert count(c, 3) == 1
    end
  end
end
