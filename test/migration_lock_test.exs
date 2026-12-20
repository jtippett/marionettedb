defmodule MarionetteDB.MigrationLockTest do
  @moduledoc "The migration lock against a real server: who it keeps out, and when it ends."
  use ExUnit.Case, async: false

  import MarionetteDB.TestSupport
  import MarionetteDB.TestSupport.Migration
  alias MarionetteDB.{Admin, Context, Error}
  alias MarionetteDB.Adapter.MariaDB.Hold

  @moduletag timeout: 120_000

  setup do
    tenant = unique("tenant")
    ctx = Context.new(VDB.Test, tenant_id: tenant)
    {:ok, db} = MarionetteDB.open(ctx, "main", create: true)

    %{
      ctx: ctx,
      db: db,
      # The same tenant, through another gateway node.
      other: Context.new(VDB.Node2, tenant_id: tenant),
      name: record(VDB.Test, db).physical_name,
      admin: Admin.Context.new(VDB.Test, principal: "ops", capabilities: [:inventory, :operate])
    }
  end

  @init {"1", "CREATE TABLE notes (id INT PRIMARY KEY, body VARCHAR(99))"}
  @second {"2", "ALTER TABLE notes ADD COLUMN extra INT"}

  defp lock(c, ctx \\ nil, fun), do: MarionetteDB.with_migration_lock(c.db, ctx || c.ctx, fun)

  # The server's connection id of the session that holds the lock, or nil.
  defp locker(name), do: one!("SELECT IS_USED_LOCK('marionettedb:#{Hold.id(name)}:lock')")

  # Holds the lock in another process until told to stop.
  defp hold(c, ctx \\ nil) do
    test = self()

    pid =
      spawn(fn ->
        lock(c, ctx, fn ->
          send(test, :held)
          receive do: (:stop -> :ok)
        end)

        send(test, :released)
      end)

    assert_receive :held, 5_000
    pid
  end

  defp columns(c),
    do:
      root!(
        "SELECT column_name FROM information_schema.columns WHERE table_schema = '#{c.name}' " <>
          "AND table_name = 'notes' ORDER BY ordinal_position"
      ).rows
      |> List.flatten()

  test "returns what the function returned, and may be nested by the same process", c do
    assert {:ok, :done} = lock(c, fn -> :done end)
    assert {:ok, {:ok, :inner}} = lock(c, fn -> lock(c, fn -> :inner end) end)
    # Nesting through another node is still this process, and this lock.
    assert {:ok, {:ok, :inner}} = lock(c, fn -> lock(c, c.other, fn -> :inner end) end)
    assert locker(c.name) == nil
  end

  test "a second caller is refused at once, on the same node and on another", c do
    holder = hold(c)

    for ctx <- [c.ctx, c.other] do
      started = System.monotonic_time(:millisecond)

      assert {:error, %Error{category: :conflict}} =
               lock(c, ctx, fn -> flunk("ran under a lock that was not obtained") end)

      assert System.monotonic_time(:millisecond) - started < 1_000
    end

    send(holder, :stop)
    assert_receive :released, 5_000
    assert {:ok, :mine} = lock(c, c.other, fn -> :mine end)
  end

  test "two nodes exclude each other: never two callers inside", c do
    inside = :atomics.new(1, [])

    answers =
      for i <- 1..24 do
        Task.async(fn ->
          lock(c, if(rem(i, 2) == 0, do: c.ctx, else: c.other), fn ->
            n = :atomics.add_get(inside, 1, 1)
            Process.sleep(20)
            :atomics.sub(inside, 1, 1)
            n
          end)
        end)
      end
      |> Task.await_many(60_000)

    entered = for {:ok, n} <- answers, do: n
    assert entered != []
    assert Enum.all?(entered, &(&1 == 1))

    assert Enum.all?(
             answers -- Enum.map(entered, &{:ok, &1}),
             &match?({:error, %Error{category: :conflict}}, &1)
           )
  end

  describe "the lock is released" do
    test "when the function returns", c do
      assert {:ok, _} = lock(c, fn -> assert is_integer(locker(c.name)) end)
      assert locker(c.name) == nil
      assert {:ok, :next} = lock(c, c.other, fn -> :next end)
    end

    test "when the function raises, exits or throws", c do
      assert_raise RuntimeError, "boom", fn -> lock(c, fn -> raise "boom" end) end
      assert locker(c.name) == nil
      assert catch_exit(lock(c, fn -> exit(:gone) end)) == :gone
      assert locker(c.name) == nil
      assert catch_throw(lock(c, fn -> throw(:ball) end)) == :ball
      assert locker(c.name) == nil
      assert {:ok, :next} = lock(c, c.other, fn -> :next end)
    end

    test "when the process that holds it is killed", c do
      holder = hold(c)
      assert is_integer(locker(c.name))
      Process.exit(holder, :kill)
      wait_for(fn -> locker(c.name) == nil end)
      assert {:ok, :next} = lock(c, c.other, fn -> :next end)
    end
  end

  describe "migrate/4" do
    test "runs under the lock its own process holds", c do
      assert {:ok, {:ok, %{applied: ["1"]}}} =
               lock(c, fn -> MarionetteDB.migrate(c.db, c.ctx, [@init]) end)

      # Through another node as well: the lock is the process's, not the node's.
      assert {:ok, {:ok, %{applied: ["2"]}}} =
               lock(c, fn -> MarionetteDB.migrate(c.db, c.other, [@init, @second]) end)

      assert columns(c) == ~w(id body extra)
    end

    test "takes the lock for itself, and gives it back", c do
      assert {:ok, %{applied: ["1"]}} = MarionetteDB.migrate(c.db, c.ctx, [@init])
      assert locker(c.name) == nil
      assert {:ok, :free} = lock(c, c.other, fn -> :free end)
    end

    test "is refused for anyone else while the lock is held, and changes nothing", c do
      {:ok, _} = MarionetteDB.migrate(c.db, c.ctx, [@init])
      holder = hold(c)

      for ctx <- [c.ctx, c.other] do
        started = System.monotonic_time(:millisecond)
        assert {:error, %Error{category: :conflict}} = MarionetteDB.migrate(c.db, ctx, [@init, @second])
        assert System.monotonic_time(:millisecond) - started < 2_000
      end

      assert columns(c) == ~w(id body)
      # With nothing to apply there is nothing to refuse.
      assert {:ok, %{applied: []}} = MarionetteDB.migrate(c.db, c.other, [@init])

      send(holder, :stop)
      assert_receive :released, 5_000
      assert {:ok, %{applied: ["2"]}} = MarionetteDB.migrate(c.db, c.other, [@init, @second])
    end

    test "a task started under the lock does not hold it", c do
      {:ok, _} = MarionetteDB.migrate(c.db, c.ctx, [@init])

      assert {:ok, {:error, %Error{category: :conflict}}} =
               lock(c, fn ->
                 Task.await(Task.async(fn -> MarionetteDB.migrate(c.db, c.ctx, [@init, @second]) end))
               end)

      assert columns(c) == ~w(id body)
    end
  end

  describe "when the lock's session is lost" do
    test "a migration under it does not swap", c do
      {:ok, _} = MarionetteDB.migrate(c.db, c.ctx, [@init])

      assert {:ok, {:error, %Error{category: :conflict} = error}} =
               lock(c, fn ->
                 root!("KILL CONNECTION #{locker(c.name)}")
                 wait_for(fn -> locker(c.name) == nil end)
                 MarionetteDB.migrate(c.db, c.ctx, [@init, @second])
               end)

      assert error.message =~ "lock"
      assert columns(c) == ~w(id body)
      assert leftovers(c.name) == []
      assert {:ok, %{applied: ["2"]}} = MarionetteDB.migrate(c.db, c.ctx, [@init, @second])
    end

    test "nor one already running, and nobody can take the lock until it has ended", c do
      {:ok, _} = MarionetteDB.migrate(c.db, c.ctx, [{"0", numbers()}])
      files = [{"0", numbers()}, {"1", slow(3)}]
      task = Task.async(fn -> MarionetteDB.migrate(c.db, c.ctx, files) end)
      wait_for(fn -> running_file(c.name) end)

      root!("KILL CONNECTION #{locker(c.name)}")
      wait_for(fn -> locker(c.name) == nil end)

      # The lock is free on the server, but its migration is still going.
      assert is_integer(holder(c.name))
      assert {:error, %Error{category: :conflict}} = lock(c, c.other, fn -> flunk("got in") end)

      assert {:error, %Error{category: :conflict}} = Task.await(task, 60_000)
      assert {:ok, [%{name: "0"}]} = MarionetteDB.migrations(c.db, c.ctx)
      assert leftovers(c.name) == []
      assert {:ok, :free} = lock(c, c.other, fn -> :free end)
    end
  end

  test "is a tenant call like any other: ownership and suspension apply", c do
    stranger = Context.new(VDB.Test, tenant_id: unique("stranger"))
    assert {:error, %Error{category: :not_found}} = lock(c, stranger, fn -> flunk("ran") end)

    {:ok, _} = Admin.suspend(c.admin, c.db.id)
    assert {:error, %Error{category: :forbidden}} = lock(c, fn -> flunk("ran") end)
    assert locker(c.name) == nil
  end
end
