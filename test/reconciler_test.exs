defmodule MarionetteDB.ReconcilerTest do
  use ExUnit.Case, async: false

  import MarionetteDB.TestSupport
  alias MarionetteDB.{Admin, Context, Credentials, Error, Instance, Reconciler}
  alias MarionetteDB.Registry.Record

  setup do
    ctx = Context.new(VDB.Test, tenant_id: unique("tenant"))
    admin = Admin.Context.new(VDB.Test, principal: "ops", capabilities: [:inventory, :operate])
    %{ctx: ctx, admin: admin, instance: Instance.fetch!(VDB.Test)}
  end

  defp ready(ctx, key \\ "db") do
    {:ok, db} = MarionetteDB.open(ctx, key, create: true)
    {:ok, _} = MarionetteDB.query(db, ctx, "CREATE TABLE t (id INT PRIMARY KEY)")
    {:ok, _} = MarionetteDB.query(db, ctx, "INSERT INTO t VALUES (1)")
    {db, record(VDB.Test, db).physical_name}
  end

  # Findings about one database. The host is shared with the rest of the suite,
  # so a run reports plenty that is not this test's business.
  defp findings(instance, name, opts \\ []) do
    {:ok, all} = Reconciler.run(instance, opts)
    all |> Enum.filter(&(&1.physical_name == name)) |> Enum.map(&{&1.kind, &1.action}) |> Enum.sort()
  end

  defp exists(name) do
    %{rows: [[dbs]]} = root!("SELECT COUNT(*) FROM information_schema.schemata WHERE schema_name = '#{name}'")
    %{rows: [[users]]} = root!("SELECT COUNT(*) FROM mysql.user WHERE user = '#{name}'")
    {dbs, users}
  end

  defp insert_record(instance, ctx, key, attrs) do
    record =
      struct!(
        %Record{
          id: Base.encode16(:crypto.strong_rand_bytes(16), case: :lower),
          tenant_id: ctx.tenant_id,
          external_key: key,
          host_id: instance.host.id,
          key_id: instance.key_id,
          physical_name: Credentials.new_physical_name(),
          created_at: DateTime.add(DateTime.utc_now(), -3600, :second)
        },
        attrs
      )

    {:ok, record} = Instance.registry(instance, :insert, [record])
    record
  end

  test "a healthy database produces no findings", c do
    {_db, name} = ready(c.ctx)
    assert findings(c.instance, name) == []
  end

  describe "interrupted provisioning" do
    test "a worker that died before creating anything", c do
      record = insert_record(c.instance, c.ctx, "early", %{})
      assert findings(c.instance, record.physical_name) == [stalled_provisioning: :repaired]
      {:ok, db} = MarionetteDB.open(c.ctx, "early")
      assert {:ok, _} = MarionetteDB.query(db, c.ctx, "CREATE TABLE ok (id INT)")
    end

    test "a worker that died after creating the database but before the account", c do
      record = insert_record(c.instance, c.ctx, "midway", %{})
      root!("CREATE DATABASE `#{record.physical_name}`")
      assert findings(c.instance, record.physical_name) == [stalled_provisioning: :repaired]
      {:ok, db} = MarionetteDB.open(c.ctx, "midway")
      assert {:ok, %{rows: [[1]]}} = MarionetteDB.query(db, c.ctx, "SELECT 1")
    end

    test "a worker that died after creating everything but before publishing", c do
      record = insert_record(c.instance, c.ctx, "late", %{})
      {:ok, secrets} = Instance.secrets(c.instance, record)
      options = Instance.account_options(c.instance, record)
      :ok = c.instance.adapter.provision(c.instance.host, record.physical_name, secrets, options)
      assert findings(c.instance, record.physical_name) == [stalled_provisioning: :repaired]
      assert {:ok, _} = MarionetteDB.open(c.ctx, "late")
    end

    test "creation that is merely in progress is left alone", c do
      record = insert_record(c.instance, c.ctx, "fresh", %{created_at: DateTime.utc_now()})
      assert findings(c.instance, record.physical_name) == []
      assert {:ok, %{state: :provisioning}} = Admin.get(c.admin, record.id)
    end
  end

  describe "interrupted purge" do
    test "a worker that died before dropping anything, and one that died after", c do
      {db, name} = ready(c.ctx, "p1")
      {:ok, _} = Admin.delete(c.admin, db.id, confirmation: "p1")
      rec = record(VDB.Test, db)
      {:ok, _} = Instance.registry(c.instance, :update, [rec.id, rec.generation, %{state: :purging}])
      assert exists(name) == {1, 1}

      assert findings(c.instance, name) == [stalled_purge: :repaired]
      assert exists(name) == {0, 0}
      assert {:ok, %{state: :deleted}} = Admin.get(c.admin, db.id)

      # Dropped on the host, but the registry was never told.
      {db2, name2} = ready(c.ctx, "p2")
      {:ok, _} = Admin.delete(c.admin, db2.id, confirmation: "p2")
      rec2 = record(VDB.Test, db2)
      {:ok, _} = Instance.registry(c.instance, :update, [rec2.id, rec2.generation, %{state: :purging}])
      :ok = c.instance.adapter.drop(c.instance.host, name2)

      assert findings(c.instance, name2) == [stalled_purge: :repaired]
      assert {:ok, %{state: :deleted}} = Admin.get(c.admin, db2.id)
    end

    test "objects left behind for a deleted record are dropped", c do
      {db, name} = ready(c.ctx, "left")
      {:ok, _} = Admin.delete(c.admin, db.id, confirmation: "left", retention_ms: 0)
      root!("CREATE DATABASE `#{name}`")
      assert findings(c.instance, name) == [undeleted: :repaired]
      assert exists(name) == {0, 0}
    end
  end

  describe "drift" do
    test "a missing database or account is re-created", c do
      {db, name} = ready(c.ctx)
      root!("DROP DATABASE `#{name}`")
      assert findings(c.instance, name) == [missing_database: :repaired]
      assert {:error, %Error{code: 1146}} = MarionetteDB.query(db, c.ctx, "SELECT * FROM t")

      root!("DROP USER '#{name}'@'%'")
      assert findings(c.instance, name) == [missing_account: :repaired]
      assert {:ok, _} = MarionetteDB.query(db, c.ctx, "SELECT 1")
      assert findings(c.instance, name) == []
    end

    test "extra privileges and changed account options are reset", c do
      {db, name} = ready(c.ctx)
      root!("GRANT CREATE VIEW, TRIGGER ON `#{name}`.* TO '#{name}'@'%'")
      assert findings(c.instance, name) == [account_drift: :repaired]
      assert findings(c.instance, name) == []
      assert {:error, {:engine, 1142, _}} = direct_sql(VDB.Test, db, "CREATE VIEW v AS SELECT 1")

      root!("GRANT SELECT ON *.* TO '#{name}'@'%'")
      assert findings(c.instance, name) == [account_drift: :repaired]
      assert {:error, {:engine, _, _}} = direct_sql(VDB.Test, db, "SELECT COUNT(*) FROM mysql.global_priv")

      root!("ALTER USER '#{name}'@'%' WITH MAX_USER_CONNECTIONS 50")
      assert findings(c.instance, name) == [account_drift: :repaired]

      root!("GRANT SELECT ON `marionettedb_registry_test`.* TO '#{name}'@'%'")
      assert findings(c.instance, name) == [account_drift: :repaired]
      assert findings(c.instance, name) == []

      assert {:ok, %{rows: [[1]]}} = MarionetteDB.query(db, c.ctx, "SELECT * FROM t"),
             "data survives the reset"
    end

    test "a changed default character set is reset", c do
      {_db, name} = ready(c.ctx)
      root!("ALTER DATABASE `#{name}` CHARACTER SET latin1")
      assert findings(c.instance, name) == [charset_drift: :repaired]
      assert findings(c.instance, name) == []
    end

    test "lock state follows the registry", c do
      {db, name} = ready(c.ctx)
      root!("ALTER USER '#{name}'@'%' ACCOUNT LOCK")
      assert findings(c.instance, name) == [lock_mismatch: :repaired]
      assert {:ok, _} = MarionetteDB.query(db, c.ctx, "SELECT 1")

      {:ok, _} = Admin.suspend(c.admin, db.id)
      root!("ALTER USER '#{name}'@'%' ACCOUNT UNLOCK")
      assert findings(c.instance, name) == [lock_mismatch: :repaired]
      assert {:error, {:engine, 4151, _}} = direct(VDB.Test, db)

      # Repairing a suspended database's account must not leave it unlocked.
      root!("DROP USER '#{name}'@'%'")
      assert findings(c.instance, name) == [missing_account: :repaired]
      assert {:error, {:engine, 4151, _}} = direct(VDB.Test, db)
      assert findings(c.instance, name) == []
    end
  end

  describe "things with no record" do
    test "orphans are reported and never touched", c do
      name = Credentials.new_physical_name()
      root!("CREATE DATABASE `#{name}`")
      root!("CREATE USER '#{name}'@'%' IDENTIFIED BY 'whatever'")

      assert findings(c.instance, name) == [orphan_account: :reported, orphan_database: :reported]
      assert exists(name) == {1, 1}

      root!("DROP DATABASE `#{name}`")
      root!("DROP USER '#{name}'@'%'")
    end

    test "a prepared XA transaction left by a tenant is rolled back", c do
      {db, _name} = ready(c.ctx)
      {:ok, conn} = direct(VDB.Test, db)
      alias MarionetteDB.Adapter.MariaDB.Conn

      for sql <- ["XA START 'stray'", "INSERT INTO t VALUES (2)", "XA END 'stray'", "XA PREPARE 'stray'"],
          do: {:ok, _} = Conn.command(conn, sql)

      Conn.close(conn)
      assert %{rows: [_ | _]} = root!("XA RECOVER")

      {:ok, all} = Admin.reconcile(c.admin)
      assert %{kind: :prepared_xa, action: :repaired} in Enum.map(all, &Map.take(&1, [:kind, :action]))
      assert %{rows: []} = root!("XA RECOVER")
      assert {:ok, %{rows: [[1]]}} = MarionetteDB.query(db, c.ctx, "SELECT COUNT(*) FROM t")
    end
  end
end
