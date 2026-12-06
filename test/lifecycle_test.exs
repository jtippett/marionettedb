defmodule MarionetteDB.LifecycleTest do
  use ExUnit.Case, async: false

  import MarionetteDB.TestSupport
  alias MarionetteDB.{Admin, Context, Error, Instance, Lifecycle}

  @slow "SELECT COUNT(*) FROM seq_1_to_100000 a JOIN seq_1_to_100000 b ON a.seq <> b.seq"

  setup do
    tenant = unique("tenant")
    ctx = Context.new(VDB.Test, tenant_id: tenant)
    {:ok, db} = MarionetteDB.open(ctx, "thread-1", create: true)
    {:ok, _} = MarionetteDB.query(db, ctx, "CREATE TABLE notes (id INT PRIMARY KEY, body TEXT)")
    {:ok, _} = MarionetteDB.query(db, ctx, "INSERT INTO notes VALUES (1, 'kept')")

    admin = Admin.Context.new(VDB.Test, principal: "ops@example.com", capabilities: [:inventory, :operate])
    # The second node has the record cached before anything changes.
    ctx2 = Context.new(VDB.Node2, tenant_id: tenant)
    {:ok, db2} = MarionetteDB.open(ctx2, "thread-1")
    {:ok, _} = MarionetteDB.query(db2, ctx2, "SELECT 1")

    %{ctx: ctx, db: db, admin: admin, ctx2: ctx2, db2: db2, name: record(VDB.Test, db).physical_name}
  end

  defp exists(name) do
    %{rows: [[dbs]]} = root!("SELECT COUNT(*) FROM information_schema.schemata WHERE schema_name = '#{name}'")
    %{rows: [[users]]} = root!("SELECT COUNT(*) FROM mysql.user WHERE user = '#{name}'")
    {dbs, users}
  end

  describe "suspend and resume" do
    test "suspension is immediate on every node and ends work in flight", c do
      in_flight = Task.async(fn -> MarionetteDB.query(c.db2, c.ctx2, @slow) end)
      Process.sleep(300)

      assert {:ok, %{state: :suspended}} = Admin.suspend(c.admin, c.db.id)

      # The statement running through the other node was killed by the server, well before its deadline.
      assert {:error, %Error{category: category}} = Task.await(in_flight, 3_000)
      assert category in [:unavailable, :timeout]

      # The other node's cache still says "ready"; the server's refusal makes it look again.
      assert {:error, %Error{category: :forbidden, message: "the database is suspended"}} =
               MarionetteDB.query(c.db2, c.ctx2, "SELECT 1")

      assert {:error, %Error{category: :forbidden}} = MarionetteDB.query(c.db, c.ctx, "SELECT 1")
      assert {:error, %Error{category: :forbidden}} = MarionetteDB.open(c.ctx, "thread-1")

      # The lock is on the server, so even the right password no longer works.
      assert {:error, {:engine, 4151, _}} = direct(VDB.Test, c.db)

      assert {:ok, %{state: :suspended}} = Admin.suspend(c.admin, c.db.id), "suspending twice is fine"
      assert {:ok, %{state: :ready, note: nil}} = Admin.resume(c.admin, c.db.id)
      assert {:ok, %{rows: [[1, "kept"]]}} = MarionetteDB.query(c.db, c.ctx, "SELECT * FROM notes")
      assert {:ok, %{rows: [[1, "kept"]]}} = MarionetteDB.query(c.db2, c.ctx2, "SELECT * FROM notes")
    end
  end

  describe "the host is kept in line with the record" do
    test "open/3 on another node sees a resume straight away", c do
      {:ok, _} = Admin.suspend(c.admin, c.db.id)
      # The refused query makes node 2 learn of, and cache, the suspension.
      assert {:error, %Error{category: :forbidden}} = MarionetteDB.query(c.db2, c.ctx2, "SELECT 1")
      assert {:error, %Error{category: :forbidden}} = MarionetteDB.open(c.ctx2, "thread-1")
      {:ok, _} = Admin.resume(c.admin, c.db.id)
      # Node 2 has "suspended" cached, well within its time to live.
      assert {:ok, _} = MarionetteDB.open(c.ctx2, "thread-1")
    end

    test "enforce/2 locks or unlocks to match the record, whatever was done before", c do
      instance = Instance.fetch!(VDB.Test)
      :ok = instance.adapter.lock(instance.host, c.name)
      assert {:error, {:engine, 4151, _}} = direct(VDB.Test, c.db)
      assert :ok = Lifecycle.enforce(instance, c.db.id)
      assert {:ok, conn} = direct(VDB.Test, c.db)
      MarionetteDB.Adapter.MariaDB.Conn.close(conn)

      {:ok, _} = Admin.suspend(c.admin, c.db.id)
      :ok = instance.adapter.unlock(instance.host, c.name)
      assert :ok = Lifecycle.enforce(instance, c.db.id)
      assert {:error, {:engine, 4151, _}} = direct(VDB.Test, c.db)
    end

    test "repairing a suspended database never leaves its account open", c do
      instance = Instance.fetch!(VDB.Test)
      {:ok, _} = Admin.suspend(c.admin, c.db.id)
      root!("DROP USER '#{c.name}'@'%'")
      assert :ok = MarionetteDB.Provisioner.repair(instance, record(VDB.Test, c.db))
      assert {:error, {:engine, 4151, _}} = direct(VDB.Test, c.db)
      {:ok, _} = Admin.resume(c.admin, c.db.id)
      assert {:ok, %{rows: [[1]]}} = MarionetteDB.query(c.db, c.ctx, "SELECT COUNT(*) FROM notes")
    end

    test "a repair that loses a race with a suspension ends up locked", c do
      instance = Instance.fetch!(VDB.Test)
      stale = record(VDB.Test, c.db)
      assert stale.state == :ready
      {:ok, _} = Admin.suspend(c.admin, c.db.id)
      # A node acting on what it read before the suspension.
      assert :ok = MarionetteDB.Provisioner.repair(instance, stale)
      assert {:error, {:engine, 4151, _}} = direct(VDB.Test, c.db)
    end
  end

  describe "delete, restore and purge" do
    test "deletion needs the right confirmation", c do
      assert {:error, %Error{category: :forbidden}} = Admin.delete(c.admin, c.db.id, confirmation: "wrong")
      assert {:error, %Error{category: :forbidden}} = Admin.delete(c.admin, c.db.id, [])
      assert {:ok, _} = MarionetteDB.query(c.db, c.ctx, "SELECT 1")
    end

    test "a deleted database is unreachable at once and can be restored with all its data", c do
      assert {:ok, %{state: :pending_deletion, purge_after: %DateTime{} = purge_after}} =
               Admin.delete(c.admin, c.db.id, confirmation: "thread-1")

      assert DateTime.diff(purge_after, DateTime.utc_now(), :hour) in 166..168

      assert {:error, %Error{category: :not_found}} = MarionetteDB.query(c.db2, c.ctx2, "SELECT 1")
      assert {:error, %Error{category: :not_found}} = MarionetteDB.query(c.db, c.ctx, "SELECT 1")
      assert {:error, %Error{category: :not_found}} = MarionetteDB.open(c.ctx, "thread-1")
      assert {:error, %Error{category: :conflict}} = MarionetteDB.open(c.ctx, "thread-1", create: true)
      assert {:error, {:engine, 4151, _}} = direct(VDB.Test, c.db)
      assert exists(c.name) == {1, 1}

      # Nothing is purged before its time.
      assert Lifecycle.purge_due(Instance.fetch!(VDB.Test)) == 0
      assert exists(c.name) == {1, 1}

      assert {:ok, %{state: :suspended, purge_after: nil}} = Admin.restore(c.admin, c.db.id)
      assert {:ok, %{state: :ready}} = Admin.resume(c.admin, c.db.id)
      assert {:ok, %{rows: [[1, "kept"]]}} = MarionetteDB.query(c.db, c.ctx, "SELECT * FROM notes")
      assert {:error, %Error{category: :conflict}} = Admin.restore(c.admin, c.db.id)
    end

    test "after the retention period the database is dropped and its key can be used again", c do
      assert {:ok, %{state: :pending_deletion}} =
               Admin.delete(c.admin, c.db.id, confirmation: "thread-1", retention_ms: 1)

      Process.sleep(20)
      assert Lifecycle.purge_due(Instance.fetch!(VDB.Test)) >= 1
      assert exists(c.name) == {0, 0}
      assert {:ok, %{state: :deleted}} = Admin.get(c.admin, c.db.id)
      assert {:error, %Error{category: :not_found}} = Admin.restore(c.admin, c.db.id)
      assert {:error, %Error{category: :not_found}} = MarionetteDB.query(c.db, c.ctx, "SELECT 1")

      {:ok, again} = MarionetteDB.open(c.ctx, "thread-1", create: true)
      assert again.id != c.db.id
      assert record(VDB.Test, again).physical_name != c.name
      assert {:error, %Error{code: 1146}} = MarionetteDB.query(again, c.ctx, "SELECT * FROM notes")
    end

    test "a retention of zero purges immediately", c do
      assert {:ok, %{state: :deleted}} =
               Admin.delete(c.admin, c.db.id, confirmation: "thread-1", retention_ms: 0)

      assert exists(c.name) == {0, 0}
    end
  end

  describe "authorization and audit" do
    test "each capability is needed for its own actions", c do
      viewer = Admin.Context.new(VDB.Test, principal: "viewer", capabilities: [:inventory])
      reader = Admin.Context.new(VDB.Test, principal: "reader", capabilities: [:read_content])

      assert {:error, %Error{category: :forbidden}} = Admin.suspend(viewer, c.db.id)
      assert {:error, %Error{category: :forbidden}} = Admin.delete(reader, c.db.id, confirmation: "thread-1")
      assert {:error, %Error{category: :forbidden}} = Admin.describe(viewer, c.db.id)
      assert {:error, %Error{category: :forbidden}} = Admin.query(viewer, "SELECT 1")
      assert {:error, %Error{category: :forbidden}} = Admin.list(reader)
      assert {:error, %Error{category: :forbidden}} = Admin.export(reader, c.db.id, :local)
      assert {:error, %Error{category: :forbidden}} = Admin.reconcile(viewer)
      assert {:ok, _} = MarionetteDB.query(c.db, c.ctx, "SELECT 1")
    end

    test "privileged actions are recorded before and after, without secrets", c do
      {:ok, _} = Admin.suspend(c.admin, c.db.id)
      {:error, _} = Admin.delete(c.admin, c.db.id, confirmation: "nope")
      {:ok, _} = Admin.resume(c.admin, c.db.id)

      %{rows: rows} =
        MarionetteDB.TestRepo.query!(
          "SELECT principal, action, outcome, detail, request_id FROM marionettedb_audit WHERE database_ids = ? ORDER BY id",
          [c.db.id]
        )

      assert Enum.map(rows, fn [p, a, o, _, _] -> {p, a, o} end) == [
               {"ops@example.com", "suspend", "attempt"},
               {"ops@example.com", "suspend", "ok"},
               {"ops@example.com", "delete", "attempt"},
               {"ops@example.com", "delete", "forbidden"},
               {"ops@example.com", "resume", "attempt"},
               {"ops@example.com", "resume", "ok"}
             ]

      [[_, _, _, _, r1], [_, _, _, _, r1b] | _] = rows
      assert r1 == r1b

      text = inspect(rows)
      refute text =~ c.name
      refute text =~ elem(Instance.secret(Instance.fetch!(VDB.Test), record(VDB.Test, c.db)), 1)
    end

    test "when the audit log cannot be written, nothing privileged happens", c do
      broken =
        Admin.Context.new(VDB.Node2, principal: "ops", capabilities: [:inventory, :read_content, :operate])

      assert {:error, %Error{category: :unavailable, message: message}} = Admin.suspend(broken, c.db.id)
      assert message =~ "audit"
      assert {:error, %Error{category: :unavailable}} = Admin.query(broken, "SELECT 1")

      assert {:error, %Error{category: :unavailable}} =
               Admin.delete(broken, c.db.id, confirmation: "thread-1")

      assert {:ok, %{state: :ready}} = Admin.get(broken, c.db.id)
      assert {:ok, _} = MarionetteDB.query(c.db, c.ctx, "SELECT 1")
    end
  end

  describe "background work" do
    test "the maintenance worker purges, measures and reconciles on its own" do
      {:ok, registry} = MarionetteDB.Registry.Memory.start_link()

      {:ok, _} =
        MarionetteDB.start_link(
          name: VDB.Background,
          registry: {MarionetteDB.Registry.Memory, registry},
          host: host_opts(),
          master_key: master_key(),
          maintenance_interval_ms: 100,
          reconcile_interval_ms: 100,
          check_host: false
        )

      ctx = Context.new(VDB.Background, tenant_id: unique("tenant"))
      admin = Admin.Context.new(VDB.Background, principal: "ops", capabilities: [:inventory, :operate])
      {:ok, doomed} = MarionetteDB.open(ctx, "doomed", create: true)
      {:ok, kept} = MarionetteDB.open(ctx, "kept", create: true)
      {:ok, _} = MarionetteDB.query(kept, ctx, "CREATE TABLE t (id INT)")
      kept_name = record(VDB.Background, kept).physical_name
      {:ok, _} = Admin.delete(admin, doomed.id, confirmation: "doomed", retention_ms: 50)
      root!("ALTER USER '#{kept_name}'@'%' ACCOUNT LOCK")

      wait_until(fn ->
        match?({:ok, %{state: :deleted}}, Admin.get(admin, doomed.id)) and
          match?({:ok, %{table_count: 1}}, Admin.get(admin, kept.id)) and
          match?({:ok, _}, MarionetteDB.query(kept, ctx, "SELECT 1"))
      end)

      assert exists(record(VDB.Background, doomed).physical_name) == {0, 0}
    end
  end

  describe "host check" do
    test "a reader account that can read the mysql schema is refused" do
      root!("CREATE OR REPLACE USER 'vdb_badreader'@'%' IDENTIFIED BY 'bad-reader-pw' REQUIRE SSL")
      root!("GRANT SELECT ON *.* TO 'vdb_badreader'@'%'")
      on_exit(fn -> root!("DROP USER IF EXISTS 'vdb_badreader'@'%'") end)

      host =
        MarionetteDB.Host.new(
          Keyword.put(host_opts(), :reader, username: "vdb_badreader", password: "bad-reader-pw")
        )

      assert {:error, [problem]} = MarionetteDB.Adapter.MariaDB.check_host(host)
      assert problem =~ "reader account must not"
      assert :ok = MarionetteDB.Adapter.MariaDB.check_host(MarionetteDB.Host.new(host_opts()))
    end

    test "a canceller account that cannot stop statements is refused" do
      wrong =
        MarionetteDB.Host.new(Keyword.put(host_opts(), :canceller, username: "vdb_cancel", password: "nope"))

      assert {:error, [problem]} = MarionetteDB.Adapter.MariaDB.check_host(wrong)
      assert problem =~ "cannot log in as the canceller"

      # An account that can log in but has no right to stop other sessions.
      weak =
        MarionetteDB.Host.new(
          Keyword.put(host_opts(), :canceller, username: "vdb_reader", password: "reader-pw")
        )

      assert {:error, [problem]} = MarionetteDB.Adapter.MariaDB.check_host(weak)
      assert problem =~ "cannot stop statements"
    end
  end

  defp wait_until(fun, attempts \\ 100) do
    cond do
      fun.() -> :ok
      attempts == 0 -> flunk("condition was not met in time")
      true -> Process.sleep(100) && wait_until(fun, attempts - 1)
    end
  end
end
