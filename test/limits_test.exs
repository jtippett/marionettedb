defmodule MarionetteDB.LimitsTest do
  @moduledoc "Limits held by one database, in place of the instance's."
  use ExUnit.Case, async: false

  import MarionetteDB.TestSupport
  alias MarionetteDB.{Admin, Context, Error, Instance, Reconciler}
  alias MarionetteDB.Adapter.MariaDB.Conn

  setup do
    ctx = Context.new(VDB.Test, tenant_id: unique("tenant"))

    admin =
      Admin.Context.new(VDB.Test, principal: "ops", capabilities: [:inventory, :read_content, :operate])

    %{ctx: ctx, admin: admin}
  end

  # Holds n connections and tries one more: :ok if it was let in, else the error.
  defp connections(n, db) do
    held = for _ <- 1..n, do: elem({:ok, _} = direct(VDB.Test, db), 1)
    result = direct(VDB.Test, db)
    Enum.each(held, &Conn.close/1)

    case result do
      {:ok, conn} -> Conn.close(conn)
      error -> error
    end
  end

  defp findings(name) do
    {:ok, all} = Reconciler.run(Instance.fetch!(VDB.Test))
    all |> Enum.filter(&(&1.physical_name == name)) |> Enum.map(&{&1.kind, &1.action}) |> Enum.sort()
  end

  test "a database limited to N write connections refuses connection N+1", c do
    {:ok, db} = MarionetteDB.open(c.ctx, "three", create: true, limits: [max_write_connections: 3])
    assert {:error, {:engine, 1226, _}} = connections(3, db)
    assert :ok = connections(2, db)

    # The default stays one.
    {:ok, plain} = MarionetteDB.open(c.ctx, "plain", create: true)
    assert {:error, {:engine, 1226, _}} = connections(1, plain)
  end

  test "limits given at creation are stored and shown", c do
    limits = [max_database_bytes: 5_000_000, max_tables: 7, max_write_connections: 2]
    {:ok, db} = MarionetteDB.open(c.ctx, "limited", create: true, limits: limits)
    assert {:ok, %{limits: shown}} = Admin.get(c.admin, db.id)
    assert shown == Map.new(limits)

    # Options only apply when the database is created.
    {:ok, ^db} = MarionetteDB.open(c.ctx, "limited", create: true, limits: [max_tables: 1])
    assert {:ok, %{limits: %{max_tables: 7}}} = Admin.get(c.admin, db.id)

    {:ok, other} = MarionetteDB.open(c.ctx, "defaults", create: true)
    policy = Instance.fetch!(VDB.Test).policy

    assert {:ok, %{limits: %{max_database_bytes: bytes, max_tables: tables, max_write_connections: 1}}} =
             Admin.get(c.admin, other.id)

    assert {bytes, tables} == {policy.max_database_bytes, policy.max_tables}
  end

  test "invalid limits are refused", c do
    for limits <- [[max_tables: 0], [max_write_connections: -1], [max_database_bytes: "big"], [max_rows: 5]] do
      assert_raise ArgumentError, fn -> MarionetteDB.open(c.ctx, "bad", create: true, limits: limits) end
    end

    {:ok, db} = MarionetteDB.open(c.ctx, "good", create: true)
    assert_raise ArgumentError, fn -> Admin.set_limits(c.admin, db.id, max_write_connections: 0) end
  end

  test "set_limits changes the record and the account on the server", c do
    {:ok, db} = MarionetteDB.open(c.ctx, "changing", create: true)
    assert {:error, {:engine, 1226, _}} = connections(1, db)

    assert {:ok, %{limits: %{max_write_connections: 4, max_tables: 2}}} =
             Admin.set_limits(c.admin, db.id, max_write_connections: 4, max_tables: 2)

    assert :ok = connections(3, db)
    assert {:error, {:engine, 1226, _}} = connections(4, db)

    # nil gives the instance default back; limits not named stay.
    assert {:ok, %{limits: %{max_write_connections: 1, max_tables: 2}}} =
             Admin.set_limits(c.admin, db.id, max_write_connections: nil)

    assert {:error, {:engine, 1226, _}} = connections(1, db)

    no_operate = Admin.Context.new(VDB.Test, principal: "ops", capabilities: [:inventory, :read_content])
    assert {:error, %Error{category: :forbidden}} = Admin.set_limits(no_operate, db.id, max_tables: 9)
  end

  test "the reconciler detects and resets drift from a database's own connection limit", c do
    {:ok, db} = MarionetteDB.open(c.ctx, "drift", create: true, limits: [max_write_connections: 3])
    name = record(VDB.Test, db).physical_name
    assert findings(name) == []

    root!("ALTER USER '#{name}'@'%' WITH MAX_USER_CONNECTIONS 1")
    assert findings(name) == [account_drift: :repaired]
    assert {:error, {:engine, 1226, _}} = connections(3, db)
    assert :ok = connections(2, db)

    # A change recorded while the host was out of reach is applied the same way.
    {:ok, _} = Admin.set_limits(c.admin, db.id, max_write_connections: 5)
    root!("ALTER USER '#{name}'@'%' WITH MAX_USER_CONNECTIONS 3")
    assert findings(name) == [account_drift: :repaired]
    assert {:error, {:engine, 1226, _}} = connections(5, db)
    assert findings(name) == []
  end

  describe "size and table limits of one database" do
    setup do
      registry = start_supervised!(MarionetteDB.Registry.Memory)

      start_supervised!({
        MarionetteDB,
        # Every request reads the latest measurement.
        name: VDB.PerDatabase,
        registry: {MarionetteDB.Registry.Memory, registry},
        host: host_opts(),
        master_key: master_key(),
        policy: [max_tables: 100, max_database_bytes: 1_000_000_000],
        registry_ttl_ms: 0,
        maintenance_interval_ms: nil,
        check_host: false
      })

      %{ctx: Context.new(VDB.PerDatabase, tenant_id: unique("tenant"))}
    end

    test "take the place of the instance's", %{ctx: ctx} do
      admin = Admin.Context.new(VDB.PerDatabase, principal: "ops", capabilities: [:inventory, :operate])
      {:ok, small} = MarionetteDB.open(ctx, "small", create: true, limits: [max_tables: 1])
      {:ok, large} = MarionetteDB.open(ctx, "large", create: true)

      for db <- [small, large] do
        {:ok, _} = MarionetteDB.query(db, ctx, "CREATE TABLE a (id INT PRIMARY KEY)")
        {:ok, _} = MarionetteDB.query(db, ctx, "CREATE TABLE b (id INT PRIMARY KEY)")
        {:ok, _} = Admin.stats(admin, db.id)
      end

      assert {:error, %Error{category: :quota_exceeded, message: message}} =
               MarionetteDB.query(small, ctx, "CREATE TABLE c (id INT PRIMARY KEY)")

      assert message =~ "table limit (2 of 1)"
      assert {:ok, _} = MarionetteDB.query(large, ctx, "CREATE TABLE c (id INT PRIMARY KEY)")

      # Raised on the record, the next measurement lifts the restriction.
      {:ok, _} = Admin.set_limits(admin, small.id, max_tables: 5)
      assert {:ok, _} = MarionetteDB.query(small, ctx, "CREATE TABLE c (id INT PRIMARY KEY)")

      {:ok, _} = Admin.set_limits(admin, small.id, max_database_bytes: 1)
      {:ok, _} = Admin.stats(admin, small.id)

      assert {:error, %Error{category: :quota_exceeded, message: message}} =
               MarionetteDB.query(small, ctx, "INSERT INTO a VALUES (1)")

      assert message =~ "size limit"
      assert {:ok, _} = MarionetteDB.query(large, ctx, "INSERT INTO a VALUES (1)")
    end

    test "a recorded retry key is answered even when the database is over its size limit", %{ctx: ctx} do
      admin = Admin.Context.new(VDB.PerDatabase, principal: "ops", capabilities: [:inventory, :operate])
      {:ok, db} = MarionetteDB.open(ctx, "keyed", create: true)
      {:ok, _} = MarionetteDB.query(db, ctx, "CREATE TABLE k (id BIGINT PRIMARY KEY AUTO_INCREMENT, n INT)")
      insert = fn key -> MarionetteDB.query(db, ctx, "INSERT INTO k (n) VALUES (7)", [], retry_key: key) end
      count = fn -> elem(MarionetteDB.query(db, ctx, "SELECT COUNT(*) FROM k"), 1).rows end

      # The first answer was lost; meanwhile the database went over its limit.
      assert {:ok, first} = insert.("applied")
      {:ok, _} = Admin.set_limits(admin, db.id, max_database_bytes: 1)
      {:ok, _} = Admin.stats(admin, db.id)

      assert {:ok, ^first} = insert.("applied")
      assert count.() == [[1]]

      # A key not yet recorded, and an unkeyed write, are refused as before.
      assert {:error, %Error{category: :quota_exceeded}} = insert.("new")

      assert {:error, %Error{category: :quota_exceeded}} =
               MarionetteDB.query(db, ctx, "INSERT INTO k (n) VALUES (8)")

      assert count.() == [[1]]
    end
  end
end
