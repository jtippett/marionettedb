defmodule MarionetteDB.FaultTest do
  @moduledoc """
  Fault injection. A proxy between the gateway and the server breaks
  connections at every point of a request in turn, and the test checks what the
  caller was told against what the server actually did. The rule being tested:
  the gateway may say "I do not know", but it must never say something false,
  and it must never run anything twice.
  """
  use ExUnit.Case, async: false

  import MarionetteDB.TestSupport
  alias MarionetteDB.{Admin, Context, Error, Instance, Lifecycle, Reconciler}
  alias MarionetteDB.TestSupport.FaultProxy

  @moduletag timeout: 300_000

  setup_all do
    {:ok, proxy} = FaultProxy.start_link(port())

    {:ok, _} =
      MarionetteDB.start_link(
        name: VDB.Fault,
        registry: {MarionetteDB.Registry.Ecto, MarionetteDB.TestRepo},
        host: Keyword.put(host_opts(), :port, FaultProxy.port(proxy)),
        master_key: master_key(),
        policy: [
          query_timeout_ms: 500,
          transaction_timeout_ms: 700,
          cancel_grace_ms: 300,
          busy_wait_ms: 3_000
        ],
        maintenance_interval_ms: nil,
        check_host: false
      )

    %{proxy: proxy}
  end

  setup %{proxy: proxy} do
    FaultProxy.disarm(proxy)
    FaultProxy.refuse(proxy, false)
    tenant = unique("tenant")
    # Set up through the ordinary instance; the faulty one shares its registry and host.
    good = Context.new(VDB.Test, tenant_id: tenant)
    {:ok, db} = MarionetteDB.open(good, "main", create: true)
    {:ok, _} = MarionetteDB.query(db, good, "CREATE TABLE f (n BIGINT)")
    ctx = Context.new(VDB.Fault, tenant_id: tenant)
    {:ok, _} = MarionetteDB.query(db, ctx, "SELECT 1")
    %{ctx: ctx, good: good, db: db, name: record(VDB.Test, db).physical_name}
  end

  defp next_id, do: System.unique_integer([:positive, :monotonic])

  # How many records the client sends for one run of `fun`, on the connection after `skip` others.
  defp records(proxy, fun, skip \\ 0) do
    FaultProxy.arm(proxy, :count, skip)
    fun.()
    assert_receive {:fault_proxy, :records, n}, 5_000
    FaultProxy.disarm(proxy)
    n
  end

  defp present(c, id) do
    {:ok, %{rows: [[n]]}} = MarionetteDB.query(c.db, c.good, "SELECT COUNT(*) FROM f WHERE n = ?", [id])
    n
  end

  # Runs `op` once per fault and checks the answer against the server's state.
  # `applied` is what the server holds when the operation took effect.
  defp sweep(c, faults, op, check, applied) do
    for fault <- faults do
      id = next_id()
      FaultProxy.arm(c.proxy, fault)
      started = System.monotonic_time(:millisecond)
      result = op.(id)
      elapsed = System.monotonic_time(:millisecond) - started
      FaultProxy.disarm(c.proxy)
      found = check.(id)

      case result do
        {:ok, _} ->
          assert found == applied, "#{inspect(fault)}: reported success, server has #{found}"

        {:error, %Error{category: :outcome_unknown}} ->
          assert found in [0, applied], "#{inspect(fault)}: partial or repeated effect, server has #{found}"

        {:error, %Error{category: category}} when category in [:unavailable, :timeout] ->
          assert found == 0, "#{inspect(fault)}: reported #{category} (not applied), server has #{found}"

        other ->
          flunk("#{inspect(fault)}: unexpected answer #{inspect(other)}")
      end

      {fault, result, found, elapsed}
    end
  end

  defp unknown_and_applied(outcomes),
    do: Enum.any?(outcomes, &match?({_, {:error, %Error{category: :outcome_unknown}}, n, _} when n > 0, &1))

  defp refused_and_absent(outcomes),
    do: Enum.any?(outcomes, &match?({_, {:error, _}, 0, _}, &1))

  describe "a connection cut at every point" do
    test "of a single write: the answer is never wrong and nothing runs twice", c do
      insert = fn id -> MarionetteDB.query(c.db, c.ctx, "INSERT INTO f VALUES (?)", [id]) end
      total = records(c.proxy, fn -> {:ok, _} = insert.(next_id()) end)
      assert total >= 4

      outcomes =
        sweep(
          c,
          for(k <- 1..total, how <- [:forward, :drop], do: {:cut, k, how}),
          insert,
          &present(c, &1),
          1
        )

      # The sweep really did hit both interesting cases.
      assert unknown_and_applied(outcomes), "no cut lost the answer to an applied write"
      assert refused_and_absent(outcomes)
      assert Enum.any?(outcomes, &match?({_, {:ok, _}, 1, _}, &1))
    end

    test "of a transaction: all or nothing, and a lost COMMIT answer is reported as unknown", c do
      transaction = fn id ->
        MarionetteDB.transaction(c.db, c.ctx, [
          {"INSERT INTO f VALUES (?)", [id]},
          {"INSERT INTO f VALUES (?)", [id]}
        ])
      end

      total = records(c.proxy, fn -> {:ok, _} = transaction.(next_id()) end)

      outcomes =
        sweep(
          c,
          for(k <- 1..total, how <- [:forward, :drop], do: {:cut, k, how}),
          transaction,
          &present(c, &1),
          2
        )

      assert unknown_and_applied(outcomes), "no cut lost the answer to a COMMIT that was applied"

      # Before COMMIT is sent the gateway knows nothing was applied, and says so.
      assert Enum.any?(outcomes, fn
               {_, {:error, %Error{category: :unavailable, message: message}}, 0, _} ->
                 message =~ "not applied"

               _ ->
                 false
             end)
    end

    test "of a schema change", c do
      create = fn id -> MarionetteDB.query(c.db, c.ctx, "CREATE TABLE d#{id} (i INT)") end
      total = records(c.proxy, fn -> {:ok, _} = create.(next_id()) end)

      exists = fn id ->
        hd(
          hd(
            root!(
              "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = '#{c.name}' AND table_name = 'd#{id}'"
            ).rows
          )
        )
      end

      outcomes =
        sweep(c, for(k <- 1..total, how <- [:forward, :drop], do: {:cut, k, how}), create, exists, 1)

      assert unknown_and_applied(outcomes)
    end
  end

  describe "a keyed write cut at every point" do
    # Whatever the first call answered, repeating it with the same key through a
    # healthy node must apply the write exactly once and answer what was applied.
    defp keyed_sweep(c, op, applied) do
      {:ok, _} =
        MarionetteDB.query(
          c.db,
          c.good,
          "CREATE TABLE IF NOT EXISTS k (id BIGINT PRIMARY KEY AUTO_INCREMENT, n BIGINT)"
        )

      # The key table exists before calibrating, so every run sends the same records.
      {:ok, _} = op.(c.ctx, next_id(), "calibrate-#{next_id()}")
      total = records(c.proxy, fn -> {:ok, _} = op.(c.ctx, next_id(), "count-#{next_id()}") end)
      assert total >= 6

      outcomes =
        for k <- 1..total, how <- [:forward, :drop] do
          id = next_id()
          key = "key-#{id}"
          FaultProxy.arm(c.proxy, {:cut, k, how})
          first = op.(c.ctx, id, key)
          FaultProxy.disarm(c.proxy)

          assert {:ok, again} = op.(c.good, id, key), "#{inspect({k, how})}: the repeat failed"
          assert {:ok, ^again} = op.(c.good, id, key), "#{inspect({k, how})}: a third call differed"

          {:ok, %{rows: rows}} = MarionetteDB.query(c.db, c.good, "SELECT id FROM k WHERE n = ?", [id])
          assert length(rows) == applied, "#{inspect({k, how})}: applied #{length(rows)} times"
          assert applied?(again, rows), "#{inspect({k, how})}: the answer does not describe the applied write"

          case first do
            {:ok, _} ->
              assert first == {:ok, again}, "#{inspect({k, how})}: the repeat changed the answer"

            {:error, %Error{category: category}} ->
              assert category in [:outcome_unknown, :unavailable, :timeout]
          end

          first
        end

      # The sweep reached both the lost-COMMIT case and the not-applied case.
      assert Enum.any?(outcomes, &match?({:error, %Error{category: :outcome_unknown}}, &1))
      assert Enum.any?(outcomes, &match?({:error, %Error{category: :unavailable}}, &1))
    end

    test "of a single write: a repeat with the key applies it exactly once", c do
      op = fn ctx, n, key ->
        MarionetteDB.query(c.db, ctx, "INSERT INTO k (n) VALUES (?)", [n], retry_key: key)
      end

      keyed_sweep(c, fn ctx, n, key -> with {:ok, r} <- op.(ctx, n, key), do: {:ok, [r]} end, 1)
    end

    test "of a transaction: a repeat with the key applies it exactly once and answers the first result", c do
      op = fn ctx, n, key ->
        MarionetteDB.transaction(
          c.db,
          ctx,
          [
            {"INSERT INTO k (n) VALUES (?)", [n]},
            {"INSERT INTO k (n) VALUES (?)", [n]},
            {"SELECT MIN(id) FROM k WHERE n = ?", [n]}
          ],
          retry_key: key
        )
      end

      keyed_sweep(c, op, 2)
    end
  end

  # The stored answer names the rows that were really written.
  defp applied?([%{last_insert_id: id} | rest], rows) do
    ids = rows |> List.flatten() |> Enum.sort()

    id == hd(ids) and
      Enum.all?(rest, fn
        %{rows: [[min]]} -> min == hd(ids)
        %{last_insert_id: next} -> next in ids
      end)
  end

  describe "a server that stops answering" do
    test "never hangs a caller, and a write it may have applied is reported as unknown", c do
      insert = fn id -> MarionetteDB.query(c.db, c.ctx, "INSERT INTO f VALUES (?)", [id]) end
      total = records(c.proxy, fn -> {:ok, _} = insert.(next_id()) end)
      outcomes = sweep(c, for(k <- 1..total, do: {:blackhole, k}), insert, &present(c, &1), 1)

      for {fault, _, _, elapsed} <- outcomes do
        # Deadline 500 ms, then 300 ms for the server to confirm, then the session is killed.
        assert elapsed < 3_000, "#{inspect(fault)} took #{elapsed} ms"
      end

      assert unknown_and_applied(outcomes)
      # Afterwards the database is usable: no session was left holding its one connection.
      assert {:ok, _} = insert.(next_id())
    end
  end

  describe "a storage host that is down" do
    test "requests fail as unavailable, and lifecycle changes are recorded and applied later", c do
      admin = Admin.Context.new(VDB.Fault, principal: "ops", capabilities: [:inventory, :operate])
      FaultProxy.refuse(c.proxy, true)

      assert {:error, %Error{category: :unavailable}} = MarionetteDB.query(c.db, c.ctx, "SELECT 1")

      assert {:error, %Error{category: :unavailable}} =
               MarionetteDB.query(c.db, c.ctx, "INSERT INTO f VALUES (1)")

      # The suspension cannot reach the host, but it is recorded, and this node refuses at once.
      assert {:error, %Error{category: :unavailable, message: message}} = Admin.suspend(admin, c.db.id)
      assert message =~ "recorded"
      assert {:ok, %{state: :suspended}} = Admin.get(admin, c.db.id)
      assert {:error, %Error{category: :forbidden}} = MarionetteDB.query(c.db, c.ctx, "SELECT 1")
      # The host never heard of it: the account still accepts logins.
      assert {:ok, conn} = direct(VDB.Test, c.db)
      MarionetteDB.Adapter.MariaDB.Conn.close(conn)

      # When the host is back, the reconciler applies what was recorded.
      FaultProxy.refuse(c.proxy, false)
      assert {:ok, findings} = Reconciler.run(Instance.fetch!(VDB.Fault))
      assert %{kind: :lock_mismatch, action: :repaired} = Enum.find(findings, &(&1.database_id == c.db.id))
      assert {:error, {:engine, 4151, _}} = direct(VDB.Test, c.db)
    end

    test "inventory still works, and the reconciler reports the outage instead of guessing", c do
      admin = Admin.Context.new(VDB.Fault, principal: "ops", capabilities: [:inventory, :operate])
      FaultProxy.refuse(c.proxy, true)
      assert {:ok, %{databases: [_ | _]}} = Admin.list(admin, tenant_id: c.ctx.tenant_id)
      assert {:error, %Error{category: :unavailable}} = Admin.reconcile(admin)
      assert {:error, %Error{category: :unavailable}} = Admin.stats(admin, c.db.id)
    end
  end

  describe "a worker that dies part-way" do
    test "through creating a database: the next caller finishes it, whatever the step", c do
      create = fn key -> MarionetteDB.open(c.ctx, key, create: true) end

      # Creation uses two connections: the provisioning account, then the new account to verify it.
      counts =
        for connection <- 0..1 do
          records(c.proxy, fn -> {:ok, _} = create.(unique("calibrate")) end, connection)
        end

      for {total, connection} <- Enum.with_index(counts), k <- 1..total, how <- [:forward, :drop] do
        key = unique("key")
        FaultProxy.arm(c.proxy, {:cut, k, how}, connection)
        first = create.(key)
        FaultProxy.disarm(c.proxy)

        db =
          case first do
            {:ok, db} ->
              db

            {:error, %Error{category: :unavailable}} ->
              # What the dead worker left behind is old enough to be taken over.
              MarionetteDB.TestRepo.query!(
                "UPDATE marionettedb_databases SET created_at = created_at - INTERVAL 1 MINUTE " <>
                  "WHERE tenant_id = ? AND live_key = ?",
                [c.ctx.tenant_id, key]
              )

              assert {:ok, db} = create.(key), "retry failed after #{inspect({connection, k, how})}"
              db
          end

        assert {:ok, _} = MarionetteDB.query(db, c.ctx, "CREATE TABLE works (id INT)"),
               "unusable after #{inspect({connection, k, how})}"

        assert {:ok, %{database: true, account: true}} =
                 Instance.fetch!(VDB.Test).adapter.exists(
                   Instance.fetch!(VDB.Test).host,
                   record(VDB.Test, db).physical_name
                 )
      end
    end

    test "through purging a database: the next maintenance pass finishes it, whatever the step", c do
      admin = Admin.Context.new(VDB.Fault, principal: "ops", capabilities: [:inventory, :operate])
      instance = Instance.fetch!(VDB.Test)

      fresh = fn ->
        key = unique("purge")
        {:ok, db} = MarionetteDB.open(c.good, key, create: true)
        {:ok, _} = MarionetteDB.query(db, c.good, "CREATE TABLE t (id INT)")
        {db, key, record(VDB.Test, db).physical_name}
      end

      delete = fn {db, key, _} -> Admin.delete(admin, db.id, confirmation: key, retention_ms: 0) end

      # Deleting with no retention uses three connections: lock, drop, confirm.
      counts =
        for connection <- 0..2 do
          records(c.proxy, fn -> {:ok, _} = delete.(fresh.()) end, connection)
        end

      for {total, connection} <- Enum.with_index(counts), k <- 1..total, how <- [:forward, :drop] do
        {db, _, name} = target = fresh.()
        FaultProxy.arm(c.proxy, {:cut, k, how}, connection)
        _ = delete.(target)
        FaultProxy.disarm(c.proxy)

        # The record never says "deleted" while objects remain. Checked before
        # anything is given the chance to clean up.
        if record(VDB.Test, db).state == :deleted do
          assert {:ok, %{database: false, account: false}} = instance.adapter.exists(instance.host, name),
                 "marked deleted with objects left after #{inspect({connection, k, how})}"
        end

        # And the record is never lost: the usual workers finish the job.
        _ = Lifecycle.purge_due(instance)
        {:ok, _} = Reconciler.run(instance, stall_ms: 0)
        _ = Lifecycle.purge_due(instance)

        assert %{state: :deleted} = record(VDB.Test, db), "not purged after #{inspect({connection, k, how})}"
        assert {:ok, %{database: false, account: false}} = instance.adapter.exists(instance.host, name)
      end
    end

    test "a caller killed mid-statement has its statement stopped at once", c do
      slow = "SELECT COUNT(*) FROM seq_1_to_100000 a JOIN seq_1_to_100000 b ON a.seq <> b.seq"
      caller = spawn(fn -> MarionetteDB.query(c.db, c.ctx, slow) end)

      running = fn ->
        root!("SELECT COUNT(*) FROM information_schema.processlist WHERE user = '#{c.name}'").rows
      end

      wait_until(fn -> running.() == [[1]] end)
      Process.exit(caller, :kill)

      # Nobody is left to enforce the gateway's deadline, and the account's own
      # statement limit is 5 s away. Stopping well inside that shows the watcher did it.
      killed = System.monotonic_time(:millisecond)
      wait_until(fn -> running.() == [[0]] end, 100)
      assert System.monotonic_time(:millisecond) - killed < 2_000
      assert {:ok, _} = MarionetteDB.query(c.db, c.ctx, "SELECT 1")
    end
  end

  describe "admission" do
    test "a node at its execution limit answers busy, then recovers" do
      {:ok, registry} = MarionetteDB.Registry.Memory.start_link()

      {:ok, _} =
        MarionetteDB.start_link(
          name: VDB.Narrow,
          registry: {MarionetteDB.Registry.Memory, registry},
          host: host_opts(),
          master_key: master_key(),
          policy: [max_concurrent_executions: 2, busy_wait_ms: 200, query_timeout_ms: 3_000],
          maintenance_interval_ms: nil,
          check_host: false
        )

      ctx = Context.new(VDB.Narrow, tenant_id: unique("tenant"))
      dbs = for key <- ~w(a b c), do: elem(MarionetteDB.open(ctx, key, create: true), 1)
      [a, b, third] = dbs
      slow = "SELECT COUNT(*) FROM seq_1_to_30000 x JOIN seq_1_to_30000 y ON x.seq <> y.seq"
      busy = for db <- [a, b], do: Task.async(fn -> MarionetteDB.query(db, ctx, slow) end)
      Process.sleep(300)

      assert {:error, %Error{category: :busy}} = MarionetteDB.query(third, ctx, "SELECT 1")
      Task.await_many(busy, 10_000)
      assert {:ok, _} = MarionetteDB.query(third, ctx, "SELECT 1")
    end
  end

  describe "a registry that is down" do
    test "every call answers with an error instead of raising, and cached databases keep working" do
      {:ok, memory} = MarionetteDB.Registry.Memory.start_link()
      {:ok, _} = MarionetteDB.Audit.Memory.start_link(name: VDB.FlakyAudit)
      flag = :atomics.new(1, [])

      {:ok, _} =
        MarionetteDB.start_link(
          name: VDB.Flaky,
          registry: {MarionetteDB.TestSupport.FlakyRegistry, {memory, flag}},
          host: host_opts(),
          master_key: master_key(),
          audit: {MarionetteDB.Audit.Memory, VDB.FlakyAudit},
          registry_ttl_ms: 400,
          maintenance_interval_ms: nil,
          check_host: false
        )

      ctx = Context.new(VDB.Flaky, tenant_id: unique("tenant"))
      admin = Admin.Context.new(VDB.Flaky, principal: "ops", capabilities: [:inventory, :operate])
      {:ok, db} = MarionetteDB.open(ctx, "main", create: true)
      {:ok, _} = MarionetteDB.query(db, ctx, "CREATE TABLE t (id INT)")

      :atomics.put(flag, 1, 1)
      # Within the cache's lifetime the registry is not consulted at all.
      assert {:ok, _} = MarionetteDB.query(db, ctx, "INSERT INTO t VALUES (1)")
      Process.sleep(500)

      assert {:error, %Error{category: :unavailable, message: message}} =
               MarionetteDB.query(db, ctx, "SELECT 1")

      assert message =~ "registry"
      assert {:error, %Error{category: :unavailable}} = MarionetteDB.open(ctx, "other", create: true)
      assert {:error, %Error{category: :unavailable}} = MarionetteDB.transaction(db, ctx, [{"SELECT 1", []}])
      assert {:error, %Error{category: :unavailable}} = MarionetteDB.describe(db, ctx)
      assert {:error, %Error{category: :unavailable}} = Admin.list(admin)
      assert {:error, %Error{category: :unavailable}} = Admin.suspend(admin, db.id)

      # The audit log says how the attempt ended, not only that it began.
      assert [:attempt, :unavailable] =
               for(
                 %{action: :suspend, outcome: outcome} <- MarionetteDB.Audit.Memory.entries(VDB.FlakyAudit),
                 do: outcome
               )

      :atomics.put(flag, 1, 0)
      assert {:ok, %{rows: [[1]]}} = MarionetteDB.query(db, ctx, "SELECT COUNT(*) FROM t")
      assert {:ok, %{state: :ready}} = Admin.get(admin, db.id)
    end
  end

  defp wait_until(fun, attempts \\ 50) do
    cond do
      fun.() -> :ok
      attempts == 0 -> flunk("condition was not met in time")
      true -> Process.sleep(100) && wait_until(fun, attempts - 1)
    end
  end
end
