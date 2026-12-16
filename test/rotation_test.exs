defmodule MarionetteDB.RotationTest do
  use ExUnit.Case, async: false

  import MarionetteDB.TestSupport
  alias MarionetteDB.Adapter.MariaDB.Conn
  alias MarionetteDB.{Admin, Context, Credentials, Error, Instance}
  alias MarionetteDB.TestSupport.FaultProxy

  @key_a "rotation-test-master-key-a-0123456789abcdef"
  @key_b "rotation-test-master-key-b-0123456789abcdef"

  defp login(instance_name, record) do
    instance = Instance.fetch!(instance_name)
    {:ok, secret} = Instance.secret(instance, record)

    case Conn.connect(instance.host, record.physical_name, secret, record.physical_name) do
      {:ok, conn} ->
        Conn.close(conn)
        :ok

      {:error, error} ->
        {:error, error}
    end
  end

  describe "one database" do
    setup do
      tenant = unique("tenant")
      ctx = Context.new(VDB.Test, tenant_id: tenant)
      {:ok, db} = MarionetteDB.open(ctx, "main", create: true)
      {:ok, _} = MarionetteDB.query(db, ctx, "CREATE TABLE t (id INT PRIMARY KEY)")
      {:ok, _} = MarionetteDB.query(db, ctx, "INSERT INTO t VALUES (1)")
      ctx2 = Context.new(VDB.Node2, tenant_id: tenant)
      # The second node caches the record as it is before the rotation.
      {:ok, _} = MarionetteDB.query(db, ctx2, "SELECT 1")
      admin = Admin.Context.new(VDB.Test, principal: "ops", capabilities: [:inventory, :operate])
      %{ctx: ctx, ctx2: ctx2, db: db, admin: admin}
    end

    test "gets a new password; the old one stops working; every node carries on", c do
      before = record(VDB.Test, c.db)
      assert :ok = login(VDB.Test, before)

      assert {:ok, %{credential_version: 2, current_key: true, state: :ready}} =
               Admin.rotate_credentials(c.admin, c.db.id)

      assert {:error, {:engine, 1045, _}} = login(VDB.Test, before)
      assert :ok = login(VDB.Test, record(VDB.Test, c.db))

      # Node 2 still has the old record cached. It must re-read, not put the old password back.
      assert {:ok, %{rows: [[1]]}} = MarionetteDB.query(c.db, c.ctx2, "SELECT id FROM t")
      assert {:ok, %{rows: [[1]]}} = MarionetteDB.query(c.db, c.ctx, "SELECT id FROM t")
      assert record(VDB.Test, c.db).credential_version == 2
      assert {:error, {:engine, 1045, _}} = login(VDB.Test, before)
    end

    test "leaves a suspended database suspended", c do
      {:ok, _} = Admin.suspend(c.admin, c.db.id)
      assert {:ok, %{state: :suspended, credential_version: 2}} = Admin.rotate_credentials(c.admin, c.db.id)

      assert {:error, %Error{message: "the database is suspended"}} =
               MarionetteDB.query(c.db, c.ctx, "SELECT 1")

      # Locked on the host too, not only refused by the gateway.
      assert {:error, {:engine, 4151, _}} = login(VDB.Test, record(VDB.Test, c.db))
      {:ok, _} = Admin.resume(c.admin, c.db.id)
      assert {:ok, %{rows: [[1]]}} = MarionetteDB.query(c.db, c.ctx, "SELECT id FROM t")
    end

    test "needs the operate capability and refuses a deleted database", c do
      viewer = Admin.Context.new(VDB.Test, principal: "viewer", capabilities: [:inventory])
      assert {:error, %Error{category: :forbidden}} = Admin.rotate_credentials(viewer, c.db.id)
      assert {:error, %Error{category: :forbidden}} = Admin.rotate_outdated(viewer)

      {:ok, _} = Admin.delete(c.admin, c.db.id, confirmation: "main", retention_ms: 0)
      assert {:error, %Error{category: :not_found}} = Admin.rotate_credentials(c.admin, c.db.id)
    end

    test "rotations racing each other end with the host on the recorded password", c do
      1..6
      |> Task.async_stream(fn _ -> Admin.rotate_credentials(c.admin, c.db.id) end, max_concurrency: 6)
      |> Stream.run()

      assert :ok = login(VDB.Test, record(VDB.Test, c.db))
      assert {:ok, _} = MarionetteDB.query(c.db, c.ctx, "SELECT 1")
    end
  end

  test "a rotation that cannot reach the host is finished by the next request" do
    {:ok, proxy} = FaultProxy.start_link(port())

    start_supervised!(
      {MarionetteDB,
       name: VDB.RotFault,
       registry: {MarionetteDB.Registry.Ecto, MarionetteDB.TestRepo},
       host: Keyword.put(host_opts(), :port, FaultProxy.port(proxy)),
       master_key: master_key(),
       maintenance_interval_ms: nil,
       check_host: false}
    )

    ctx = Context.new(VDB.Test, tenant_id: unique("tenant"))
    {:ok, db} = MarionetteDB.open(ctx, "main", create: true)
    before = record(VDB.Test, db)
    admin = Admin.Context.new(VDB.RotFault, principal: "ops", capabilities: [:operate])

    FaultProxy.refuse(proxy, true)
    assert {:error, %Error{category: :unavailable, message: message}} = Admin.rotate_credentials(admin, db.id)
    assert message =~ "recorded"
    FaultProxy.refuse(proxy, false)

    # The record moved on, the host did not.
    assert record(VDB.Test, db).credential_version == 2
    assert :ok = login(VDB.Test, before)

    # The next request that knows the new record finds its login refused and repairs the account.
    faulty = Context.new(VDB.RotFault, tenant_id: ctx.tenant_id)
    assert {:ok, _} = MarionetteDB.query(db, faulty, "SELECT 1")
    assert {:error, {:engine, 1045, _}} = login(VDB.Test, before)
    assert :ok = login(VDB.Test, record(VDB.Test, db))
  end

  describe "the master key" do
    defp start(memory, opts) do
      start_supervised!(
        {MarionetteDB,
         [
           name: VDB.Rot,
           registry: {MarionetteDB.Registry.Memory, memory},
           host: host_opts(),
           maintenance_interval_ms: nil,
           check_host: false
         ] ++ opts}
      )
    end

    defp restart(memory, opts) do
      :ok = stop_supervised({MarionetteDB, VDB.Rot})
      start(memory, opts)
    end

    test "is replaced database by database, with no node ever guessing" do
      {:ok, memory} = MarionetteDB.Registry.Memory.start_link()
      ctx = Context.new(VDB.Rot, tenant_id: unique("tenant"))
      admin = Admin.Context.new(VDB.Rot, principal: "ops", capabilities: [:inventory, :operate])

      start(memory, master_key: @key_a)

      dbs =
        for n <- 1..3 do
          {:ok, db} = MarionetteDB.open(ctx, "db-#{n}", create: true)
          {:ok, _} = MarionetteDB.query(db, ctx, "CREATE TABLE t (id INT)")
          {:ok, _} = MarionetteDB.query(db, ctx, "INSERT INTO t VALUES (?)", [n])
          db
        end

      [first | _] = dbs
      {:ok, _} = Admin.suspend(admin, List.last(dbs).id)
      old = record(VDB.Rot, first)
      assert old.key_id == Credentials.key_id(@key_a)

      # A node given only the new key refuses, and does not touch the account.
      restart(memory, master_key: @key_b)

      assert {:error, %Error{category: :unavailable, message: message}} =
               MarionetteDB.query(first, ctx, "SELECT 1")

      assert message =~ "master key"
      assert {:ok, findings} = Admin.reconcile(admin)
      refute Enum.any?(findings, &(&1.database_id == first.id and &1.action == :repaired))

      # With both keys everything works, and new databases use the new key.
      restart(memory, master_key: @key_b, previous_master_keys: [@key_a])
      assert :ok = login(VDB.Rot, old)
      assert {:ok, %{rows: [[1]]}} = MarionetteDB.query(first, ctx, "SELECT id FROM t")
      assert {:ok, %{current_key: false}} = Admin.get(admin, first.id)
      {:ok, fresh} = MarionetteDB.open(ctx, "db-new", create: true)
      assert {:ok, %{current_key: true}} = Admin.get(admin, fresh.id)

      # In two bounded steps, to show it resumes.
      assert {:ok, %{rotated: 2, failed: 0, remaining: true}} = Admin.rotate_outdated(admin, limit: 2)
      assert {:ok, %{rotated: 1, failed: 0, remaining: false}} = Admin.rotate_outdated(admin)
      assert {:ok, %{rotated: 0, failed: 0, remaining: false}} = Admin.rotate_outdated(admin)

      # The old key is no longer needed.
      restart(memory, master_key: @key_b)
      assert {:ok, %{rows: [[1]]}} = MarionetteDB.query(first, ctx, "SELECT id FROM t")
      {:ok, _} = Admin.resume(admin, List.last(dbs).id)
      assert {:ok, %{rows: [[3]]}} = MarionetteDB.query(List.last(dbs), ctx, "SELECT id FROM t")

      instance = Instance.fetch!(VDB.Rot)
      old_secret = Credentials.derive(@key_a, old.host_id, old.physical_name, old.credential_version)

      assert {:error, {:engine, 1045, _}} =
               Conn.connect(instance.host, old.physical_name, old_secret, old.physical_name)
    end
  end
end
