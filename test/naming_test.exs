defmodule MarionetteDB.NamingTest do
  @moduledoc "Names chosen by the caller, and name prefixes that let instances share a server."
  use ExUnit.Case, async: false

  import MarionetteDB.TestSupport
  alias MarionetteDB.{Admin, Context, Credentials, Error, Instance, Reconciler}

  defp chosen, do: "vdb-n#{System.unique_integer([:positive])}x#{:rand.uniform(1_000_000)}"

  defp exists(name) do
    %{rows: [[dbs]]} = root!("SELECT COUNT(*) FROM information_schema.schemata WHERE schema_name = '#{name}'")
    %{rows: [[users]]} = root!("SELECT COUNT(*) FROM mysql.user WHERE user IN ('#{name}', '#{name}_ro')")
    {dbs, users}
  end

  defp orphans(instance_name, names) do
    {:ok, all} = Reconciler.run(Instance.fetch!(instance_name))
    for %{physical_name: name, kind: kind} <- all, name in names, do: {name, kind}
  end

  setup do
    %{ctx: Context.new(VDB.Test, tenant_id: unique("tenant"))}
  end

  test "a database can be given its name on the server", %{ctx: ctx} do
    name = chosen()
    {:ok, db} = MarionetteDB.open(ctx, "named", create: true, name: name)
    assert record(VDB.Test, db).physical_name == name
    assert exists(name) == {1, 2}
    {:ok, _} = MarionetteDB.query(db, ctx, "CREATE TABLE t (id INT PRIMARY KEY)")
    {:ok, _} = MarionetteDB.query(db, ctx, "INSERT INTO t VALUES (1)")
    assert {:ok, %{rows: [[1]]}} = MarionetteDB.query(db, ctx, "SELECT id FROM t", [], access: :read)

    # The grant pattern is exact: the name holds no wildcard.
    assert {:ok, %{rows: grants}} = direct_sql(VDB.Test, db, "SHOW GRANTS")
    assert Enum.any?(List.flatten(grants), &(&1 =~ "ON `#{name}`.*"))

    # Engine messages do not show it.
    assert {:error, %Error{message: message}} = MarionetteDB.query(db, ctx, "SELECT * FROM missing")
    refute message =~ name
  end

  test "the longest name fits both accounts", %{ctx: ctx} do
    name = "vdb-" <> String.duplicate("z", 54) <> Integer.to_string(100_000 + :rand.uniform(899_999))
    assert byte_size(name) == 64
    {:ok, db} = MarionetteDB.open(ctx, "long", create: true, name: name)
    assert {:ok, _} = MarionetteDB.query(db, ctx, "CREATE TABLE t (id INT PRIMARY KEY)")
    assert {:ok, _} = MarionetteDB.query(db, ctx, "SELECT * FROM t", [], access: :read)

    admin = Admin.Context.new(VDB.Test, principal: "ops", capabilities: [:operate])
    {:ok, _} = Admin.delete(admin, db.id, confirmation: "long", retention_ms: 0)
    assert exists(name) == {0, 0}
  end

  test "names are checked strictly", %{ctx: ctx} do
    for name <- [
          "orders",
          "vdborders",
          "vdb-",
          "vdb_orders",
          "vdb-or_ders",
          "vdb-Orders",
          "vdb-a-b",
          "vdb-a%",
          "vdb-a`b",
          "vdb-é",
          "other-orders",
          "vdb-" <> String.duplicate("a", 61),
          :orders,
          nil
        ] do
      assert_raise ArgumentError, fn -> MarionetteDB.open(ctx, "bad", create: true, name: name) end
    end
  end

  test "a name is never used twice", %{ctx: ctx} do
    name = chosen()
    {:ok, db} = MarionetteDB.open(ctx, "first", create: true, name: name)
    assert {:ok, ^db} = MarionetteDB.open(ctx, "first", create: true, name: name)
    assert {:error, %Error{category: :conflict}} = MarionetteDB.open(ctx, "second", create: true, name: name)

    admin = Admin.Context.new(VDB.Test, principal: "ops", capabilities: [:operate])
    {:ok, _} = Admin.delete(admin, db.id, confirmation: "first", retention_ms: 0)
    assert {:error, %Error{category: :conflict}} = MarionetteDB.open(ctx, "first", create: true, name: name)
    assert {:ok, _} = MarionetteDB.open(ctx, "first", create: true)
  end

  test "names a prefix could make" do
    assert Credentials.valid_physical_name?("vdb" <> String.duplicate("0", 24))
    assert Credentials.valid_physical_name?("vdb-orders")
    assert Credentials.valid_physical_name?("ci7-orders", "ci7")
    assert Credentials.valid_physical_name?(Credentials.new_physical_name("ci7"), "ci7")

    # Another instance's names, whose prefix begins with this one's, are not this one's.
    refute Credentials.valid_physical_name?(Credentials.new_physical_name("vdbab"), "vdb")
    refute Credentials.valid_physical_name?("vdbci-orders", "vdb")
    refute Credentials.valid_physical_name?("vdb-orders_ro", "vdb")
    refute Credentials.valid_physical_name?("vdb" <> String.duplicate("0", 24), "ci7")

    for prefix <- ["Vdb", "1db", "v-db", "v_db", "", "abcdefghijklmnopq", nil] do
      refute Credentials.valid_prefix?(prefix), inspect(prefix)

      assert_raise ArgumentError, fn ->
        MarionetteDB.Host.new(Keyword.put(host_opts(), :name_prefix, prefix))
      end
    end
  end

  describe "two instances with different prefixes on one server" do
    setup do
      for {name, prefix} <- [{VDB.PrefixA, "vdbpa"}, {VDB.PrefixB, "vdbpb"}] do
        registry = start_supervised!({MarionetteDB.Registry.Memory, []}, id: {:registry, name})

        start_supervised!(
          {MarionetteDB,
           name: name,
           registry: {MarionetteDB.Registry.Memory, registry},
           host: Keyword.put(host_opts(), :name_prefix, prefix),
           master_key: master_key(),
           maintenance_interval_ms: nil}
        )
      end

      :ok
    end

    test "each sees only its own databases" do
      names =
        for {instance, prefix} <- [{VDB.PrefixA, "vdbpa"}, {VDB.PrefixB, "vdbpb"}],
            key <- ["random", "named"] do
          ctx = Context.new(instance, tenant_id: unique("tenant"))
          opts = if key == "named", do: [name: "#{prefix}-n#{System.unique_integer([:positive])}"], else: []
          {:ok, db} = MarionetteDB.open(ctx, key, [create: true] ++ opts)
          {:ok, _} = MarionetteDB.query(db, ctx, "CREATE TABLE t (id INT PRIMARY KEY)")
          name = record(instance, db).physical_name
          assert String.starts_with?(name, prefix)
          name
        end

      # VDB.Test's prefix, "vdb", begins both of theirs.
      for instance <- [VDB.PrefixA, VDB.PrefixB, VDB.Test] do
        assert orphans(instance, names) == [], "#{inspect(instance)} reported another instance's databases"
      end

      # A real orphan is reported by the instance whose prefix it carries, and only by it.
      orphan = Credentials.new_physical_name("vdbpa")
      root!("CREATE DATABASE `#{orphan}`")
      on_exit(fn -> root!("DROP DATABASE IF EXISTS `#{orphan}`") end)
      assert orphans(VDB.PrefixA, [orphan]) == [{orphan, :orphan_database}]
      assert orphans(VDB.PrefixB, [orphan]) == []
      assert orphans(VDB.Test, [orphan]) == []
    end
  end
end
