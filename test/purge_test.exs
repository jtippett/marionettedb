defmodule MarionetteDB.PurgeTest do
  @moduledoc "Purging on the application's own clock."
  use ExUnit.Case, async: false

  import MarionetteDB.TestSupport
  alias MarionetteDB.{Admin, Context, Error}

  # Sends the background worker one tick and waits until it has handled it.
  defp tick(instance) do
    worker = Module.concat(instance, Maintenance)
    send(worker, :tick)
    _ = :sys.get_state(worker)
  end

  defp start(name, policy) do
    registry = start_supervised!({MarionetteDB.Registry.Memory, []}, id: {:registry, name})

    # The worker's own interval is long enough that only the ticks sent here run.
    start_supervised!({
      MarionetteDB,
      name: name,
      registry: {MarionetteDB.Registry.Memory, registry},
      host: host_opts(),
      master_key: master_key(),
      policy: policy,
      maintenance_interval_ms: 3_600_000,
      reconcile_interval_ms: nil,
      check_host: false
    })

    ctx = Context.new(name, tenant_id: unique("tenant"))
    admin = Admin.Context.new(name, principal: "ops", capabilities: [:inventory, :operate])
    {:ok, db} = MarionetteDB.open(ctx, "doomed", create: true)
    {:ok, _} = Admin.delete(admin, db.id, confirmation: "doomed", retention_ms: 1)
    Process.sleep(10)
    %{admin: admin, db: db, name: record(name, db).physical_name}
  end

  defp exists(name) do
    %{rows: [[n]]} = root!("SELECT COUNT(*) FROM information_schema.schemata WHERE schema_name = '#{name}'")
    n
  end

  test "with auto_purge off the worker leaves expired deletions, and purge/2 drops them" do
    c = start(VDB.OwnClock, auto_purge: false)
    tick(VDB.OwnClock)
    assert {:ok, %{state: :pending_deletion}} = Admin.get(c.admin, c.db.id)
    assert exists(c.name) == 1

    viewer = Admin.Context.new(VDB.OwnClock, principal: "viewer", capabilities: [:inventory, :read_content])
    assert {:error, %Error{category: :forbidden}} = Admin.purge(viewer, c.db.id)

    assert {:ok, %{state: :deleted}} = Admin.purge(c.admin, c.db.id)
    assert exists(c.name) == 0
    assert {:error, %Error{category: :not_found}} = Admin.purge(c.admin, c.db.id)
  end

  test "with auto_purge on (the default) the worker purges" do
    c = start(VDB.LibraryClock, [])
    tick(VDB.LibraryClock)
    assert {:ok, %{state: :deleted}} = Admin.get(c.admin, c.db.id)
    assert exists(c.name) == 0
  end

  test "purge/2 needs a database that was deleted, and ignores the retention period" do
    ctx = Context.new(VDB.Test, tenant_id: unique("tenant"))
    admin = Admin.Context.new(VDB.Test, principal: "ops", capabilities: [:inventory, :operate])
    {:ok, db} = MarionetteDB.open(ctx, "live", create: true)
    assert {:error, %Error{category: :conflict}} = Admin.purge(admin, db.id)

    {:ok, _} = Admin.delete(admin, db.id, confirmation: "live")
    assert {:ok, %{state: :deleted}} = Admin.purge(admin, db.id)
  end
end
