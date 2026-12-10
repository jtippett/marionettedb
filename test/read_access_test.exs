defmodule MarionetteDB.ReadAccessTest do
  @moduledoc """
  The read-only account through the public API, and everything that manages
  accounts: provisioning, rotation, locking, purging and the reconciler.
  """
  use ExUnit.Case, async: false

  import MarionetteDB.TestSupport
  alias MarionetteDB.{Admin, Context, Error, Instance, Reconciler}

  setup do
    ctx = Context.new(VDB.Test, tenant_id: unique("tenant"))
    {:ok, db} = MarionetteDB.open(ctx, "main", create: true)
    {:ok, _} = MarionetteDB.query(db, ctx, "CREATE TABLE t (id INT PRIMARY KEY)")
    {:ok, _} = MarionetteDB.query(db, ctx, "INSERT INTO t VALUES (1)")
    admin = Admin.Context.new(VDB.Test, principal: "ops", capabilities: [:inventory, :operate])
    %{ctx: ctx, db: db, admin: admin, name: record(VDB.Test, db).physical_name}
  end

  defp read_users(name) do
    %{rows: [[n]]} = root!("SELECT COUNT(*) FROM mysql.user WHERE user = '#{name}_ro'")
    n
  end

  defp findings(name) do
    {:ok, all} = Reconciler.run(Instance.fetch!(VDB.Test))
    all |> Enum.filter(&(&1.physical_name == name)) |> Enum.map(&{&1.kind, &1.action}) |> Enum.sort()
  end

  test "a read names the read-only account, which the server holds to SELECT", c do
    assert {:ok, %{rows: [[1]]}} = MarionetteDB.query(c.db, c.ctx, "SELECT id FROM t", [], access: :read)

    assert {:ok, [%{rows: [[1]]}, %{rows: [[1]]}]} =
             MarionetteDB.transaction(c.db, c.ctx, [{"SELECT id FROM t", []}, {"SELECT 1", []}],
               access: :read
             )

    for sql <- [
          "INSERT INTO t VALUES (2)",
          "DELETE FROM t",
          "CREATE TABLE u (id INT PRIMARY KEY)",
          "DROP TABLE t"
        ] do
      assert {:error, %Error{category: :forbidden, message: message}} =
               MarionetteDB.query(c.db, c.ctx, sql, [], access: :read)

      refute message =~ c.name, "the physical name leaked: #{message}"
    end

    assert {:error, %Error{category: :forbidden}} =
             MarionetteDB.transaction(c.db, c.ctx, [{"INSERT INTO t VALUES (3)", []}], access: :read)

    assert {:ok, %{rows: [[1]]}} = MarionetteDB.query(c.db, c.ctx, "SELECT COUNT(*) FROM t")

    assert {:error, %Error{category: :invalid_sql}} =
             MarionetteDB.query(c.db, c.ctx, "SELECT 1", [], access: :other)
  end

  test "describe reads through the read-only account while a write holds the other", c do
    {:ok, held} = direct(VDB.Test, c.db, :write)
    assert {:ok, %{tables: [%{name: "t"}]}} = MarionetteDB.describe(c.db, c.ctx)
    MarionetteDB.Adapter.MariaDB.Conn.close(held)
  end

  test "a database without a read-only account (made by 0.1) gets one on its first read", c do
    root!("DROP USER '#{c.name}_ro'@'%'")
    assert {:ok, %{rows: [[1]]}} = MarionetteDB.query(c.db, c.ctx, "SELECT id FROM t", [], access: :read)
    assert read_users(c.name) == 1
  end

  test "suspend, resume, delete and restore lock and unlock both accounts", c do
    {:ok, _} = Admin.suspend(c.admin, c.db.id)
    assert {:error, {:engine, 4151, _}} = direct(VDB.Test, c.db, :read)

    assert {:error, %Error{category: :forbidden}} =
             MarionetteDB.query(c.db, c.ctx, "SELECT 1", [], access: :read)

    {:ok, _} = Admin.resume(c.admin, c.db.id)
    assert {:ok, %{rows: [[1]]}} = MarionetteDB.query(c.db, c.ctx, "SELECT id FROM t", [], access: :read)

    {:ok, open_read} = direct(VDB.Test, c.db, :read)
    {:ok, _} = Admin.delete(c.admin, c.db.id, confirmation: "main")
    # Locking ends the read-only account's open sessions too.
    assert {:error, _} = MarionetteDB.Adapter.MariaDB.Conn.command(open_read, "SELECT 1")
    assert {:error, {:engine, 4151, _}} = direct(VDB.Test, c.db, :read)

    {:ok, _} = Admin.restore(c.admin, c.db.id)
    assert {:error, {:engine, 4151, _}} = direct(VDB.Test, c.db, :read)
    {:ok, _} = Admin.resume(c.admin, c.db.id)
    assert {:ok, conn} = direct(VDB.Test, c.db, :read)
    MarionetteDB.Adapter.MariaDB.Conn.close(conn)
  end

  test "rotation gives both accounts new, distinct passwords", c do
    instance = Instance.fetch!(VDB.Test)
    before = record(VDB.Test, c.db)
    {:ok, old_read} = Instance.secret(instance, before, :read)
    {:ok, old_write} = Instance.secret(instance, before, :write)
    refute old_read == old_write

    {:ok, _} = Admin.rotate_credentials(c.admin, c.db.id)
    {:ok, new_read} = Instance.secret(instance, record(VDB.Test, c.db), :read)
    refute new_read == old_read

    assert {:error, {:engine, 1045, _}} =
             MarionetteDB.Adapter.MariaDB.Conn.connect(instance.host, "#{c.name}_ro", old_read, c.name)

    assert {:ok, %{rows: [[1]]}} = MarionetteDB.query(c.db, c.ctx, "SELECT id FROM t", [], access: :read)
  end

  test "purge drops both accounts", c do
    {:ok, _} = Admin.delete(c.admin, c.db.id, confirmation: "main", retention_ms: 0)
    assert read_users(c.name) == 0
  end

  test "the reconciler re-creates, resets and relocks the read-only account", c do
    root!("DROP USER '#{c.name}_ro'@'%'")
    assert findings(c.name) == [missing_read_account: :repaired]
    assert read_users(c.name) == 1

    root!("GRANT INSERT ON `#{c.name}`.* TO '#{c.name}_ro'@'%'")
    assert findings(c.name) == [read_account_drift: :repaired]
    assert {:error, {:engine, 1142, _}} = direct_sql(VDB.Test, c.db, "INSERT INTO t VALUES (9)", :read)

    root!("ALTER USER '#{c.name}_ro'@'%' WITH MAX_USER_CONNECTIONS 40")
    assert findings(c.name) == [read_account_drift: :repaired]

    root!("ALTER USER '#{c.name}_ro'@'%' ACCOUNT LOCK")
    assert findings(c.name) == [lock_mismatch: :repaired]
    assert findings(c.name) == []
    assert {:ok, %{rows: [[1]]}} = MarionetteDB.query(c.db, c.ctx, "SELECT id FROM t", [], access: :read)
  end

  test "a read-only account with no record is reported as an orphan" do
    name = MarionetteDB.Credentials.new_physical_name()
    root!("CREATE USER '#{name}_ro'@'%' IDENTIFIED BY 'whatever'")
    on_exit(fn -> root!("DROP USER IF EXISTS '#{name}_ro'@'%'") end)
    assert findings(name) == [orphan_read_account: :reported]
  end
end
