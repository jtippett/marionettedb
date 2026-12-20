defmodule MarionetteDB.MigrateFaultTest do
  @moduledoc """
  Migrations broken at every point. Whatever is cut, killed or silenced:

    * the answer is true: success means applied, any error but `:outcome_unknown` means not;
    * the database is wholly before the migration or wholly after it;
    * repeating the call applies each file exactly once;
    * no write accepted from another node is lost;
    * nothing is left behind after the repeat.
  """
  use ExUnit.Case, async: false

  import MarionetteDB.TestSupport
  import MarionetteDB.TestSupport.Migration
  alias MarionetteDB.{Context, Error, Instance, Reconciler}
  alias MarionetteDB.TestSupport.FaultProxy

  @moduletag timeout: 900_000

  # The connections of one migration, in order: the read of what is applied, the
  # session of the migration lock, the holder, the two sessions of the temporary
  # account, and the one that settles.
  @lock 1
  @holder 2
  @define 3
  @files 4
  @settle 5

  setup_all do
    {:ok, proxy} = FaultProxy.start_link(port())

    {:ok, _} =
      MarionetteDB.start_link(
        name: VDB.MigrateFault,
        registry: {MarionetteDB.Registry.Ecto, MarionetteDB.TestRepo},
        host: Keyword.put(host_opts(), :port, FaultProxy.port(proxy)),
        master_key: master_key(),
        policy: [cancel_grace_ms: 300, busy_wait_ms: 3_000],
        maintenance_interval_ms: nil,
        check_host: false
      )

    %{proxy: proxy}
  end

  setup %{proxy: proxy} do
    FaultProxy.disarm(proxy)
    tenant = unique("tenant")
    good = Context.new(VDB.Test, tenant_id: tenant)
    {:ok, db} = MarionetteDB.open(good, "main", create: true)
    files = [{"0000", "CREATE TABLE ledger (file VARCHAR(9)); CREATE TABLE log (n INT);" <> numbers()}]
    {:ok, _} = MarionetteDB.migrate(db, good, files)
    ctx = Context.new(VDB.MigrateFault, tenant_id: tenant)
    {:ok, _} = MarionetteDB.migrations(db, ctx)

    %{
      ctx: ctx,
      good: good,
      db: db,
      name: record(VDB.Test, db).physical_name,
      files: files
    }
  end

  # A writer on a healthy node, all the while. Returns the numbers it was told were stored.
  defp with_writer(c, fun) do
    stop = :atomics.new(1, [])
    writer = Task.async(fn -> write(c, stop, 0, []) end)
    result = fun.()
    :atomics.put(stop, 1, 1)
    told = Task.await(writer, 60_000)
    stored = root!("SELECT n FROM `#{c.name}`.log").rows |> List.flatten() |> Enum.frequencies()

    for {n, answer} <- told do
      case answer do
        {:ok, _} -> assert stored[n] == 1, "write #{n} was accepted and is stored #{inspect(stored[n])} times"
        {:error, %Error{category: :busy}} -> refute is_map_key(stored, n)
        other -> flunk("write #{n}: #{inspect(other)}")
      end
    end

    assert length(told) > 10
    result
  end

  defp write(c, stop, n, acc) do
    if :atomics.get(stop, 1) == 1,
      do: acc,
      else:
        write(c, stop, n + 1, [{n, MarionetteDB.query(c.db, c.good, "INSERT INTO log VALUES (?)", [n])} | acc])
  end

  defp next_file(files) do
    n = files |> length() |> Integer.to_string() |> String.pad_leading(4, "0")
    files ++ [{n, "INSERT INTO ledger (file) VALUES ('#{n}'); ALTER TABLE ledger ADD c#{n} INT"}]
  end

  defp applied?(c, file),
    do: one!("SELECT COUNT(*) FROM `#{c.name}`.marionettedb_migrations WHERE name = '#{file}'") == 1

  defp effects(c, file) do
    rows = one!("SELECT COUNT(*) FROM `#{c.name}`.ledger WHERE file = '#{file}'")

    columns =
      one!(
        "SELECT COUNT(*) FROM information_schema.columns WHERE table_schema = '#{c.name}' AND column_name = 'c#{file}'"
      )

    {rows, columns}
  end

  defp check(c, files, label, result) do
    {file, _} = List.last(files)
    applied = applied?(c, file)
    assert effects(c, file) == if(applied, do: {1, 1}, else: {0, 0}), "#{label}: half applied"

    case result do
      {:ok, %{applied: [^file]}} -> assert applied, "#{label}: reported success, not applied"
      {:error, %Error{category: :outcome_unknown}} -> :ok
      {:error, %Error{} = e} -> refute applied, "#{label}: reported #{inspect(e)}, but applied"
    end

    expected = if applied, do: [], else: [file]
    assert {:ok, %{applied: ^expected}} = repeat(c, c.good, files), label
    assert effects(c, file) == {1, 1}, "#{label}: applied twice, or not at all"
    {label, applied, result}
  end

  # The database's lock is refused, at once, until the interrupted call has
  # answered and the server has ended the session of its migration.
  defp repeat(c, ctx, files, attempts \\ 400) do
    case MarionetteDB.migrate(c.db, ctx, files) do
      {:error, %Error{category: :conflict, details: nil}} when attempts > 0 ->
        Process.sleep(25)
        repeat(c, ctx, files, attempts - 1)

      answer ->
        answer
    end
  end

  # How many records the client sends on one of a migration's connections.
  defp records(c, files, connection) do
    files = next_file(files)
    FaultProxy.arm(c.proxy, :count, connection)
    {:ok, %{applied: [_]}} = MarionetteDB.migrate(c.db, c.ctx, files)
    assert_receive {:fault_proxy, :records, n}, 5_000
    FaultProxy.disarm(c.proxy)
    {n, files}
  end

  defp sweep(c, files, faults, opts \\ []) do
    {outcomes, _} =
      Enum.map_reduce(faults, files, fn rules, files ->
        files = next_file(files)
        for {rule, connection} <- rules, do: FaultProxy.arm(c.proxy, rule, connection)
        started = System.monotonic_time(:millisecond)
        result = MarionetteDB.migrate(c.db, c.ctx, files, opts)
        elapsed = System.monotonic_time(:millisecond) - started
        FaultProxy.disarm(c.proxy)
        label = "#{inspect(rules)} (#{elapsed} ms)"

        # A migration that runs out of time before the record was never silenced.
        for {{:blackhole, k}, _} <- rules,
            do: assert_receive({:fault_proxy, :records, ^k}, 5_000, "#{label}: record #{k} was never sent")

        {check(c, files, label, result), files}
      end)

    # If the very last clean-up was cut, the reconciler is what finishes it.
    {:ok, _} = Reconciler.run(Instance.fetch!(VDB.Test))
    assert leftovers(c.name) == []
    outcomes
  end

  # Cutting after record k leaves the server where dropping record k + 1 would. Set
  # MARIONETTEDB_TEST_ALL_CUTS to try both.
  defp cuts(range) do
    hows = if System.get_env("MARIONETTEDB_TEST_ALL_CUTS"), do: [:forward, :drop], else: [:forward]
    for k <- range, how <- hows, do: {:cut, k, how}
  end

  test "the session of the migration lock is cut at every point", c do
    {total, files} = records(c, c.files, @lock)
    assert total >= 4
    outcomes = sweep(c, files, for(cut <- cuts(1..total), do: [{cut, @lock}]))

    # Without the lock nothing is tried; once the migration is done, losing it changes nothing.
    assert Enum.any?(outcomes, &match?({_, false, {:error, %Error{category: :unavailable}}}, &1))
    assert Enum.any?(outcomes, &match?({_, true, {:ok, _}}, &1))
    refute Enum.any?(outcomes, &match?({_, _, {:error, %Error{category: :outcome_unknown}}}, &1))
  end

  test "the holding session is cut at every point", c do
    {total, files} = records(c, c.files, @holder)
    assert total > 40

    outcomes =
      with_writer(c, fn -> sweep(c, files, for(cut <- cuts(1..(total + 4)), do: [{cut, @holder}])) end)

    # The answer to the swap was lost, and the record inside the database supplied it.
    assert Enum.any?(outcomes, &match?({_, true, {:ok, _}}, &1))
    assert Enum.any?(outcomes, &match?({_, false, {:error, %Error{category: :unavailable}}}, &1))
    refute Enum.any?(outcomes, &match?({_, _, {:error, %Error{category: :outcome_unknown}}}, &1))
  end

  test "the holding session is cut, and then the one that would settle it", c do
    {total, files} = records(c, c.files, @holder)
    # Only the last part, around the swap, can leave the outcome open.
    faults =
      for k <- (total - 24)..total,
          how <- [:forward, :drop],
          do: [{{:cut, k, how}, @holder}, {{:cut, 3, :drop}, @settle}]

    # The record number of RENAME changes when a concurrent writer owns a
    # slot. First cover the swap with stable record numbers, then exercise
    # every cut again under writes. Every attempt still checks the data and retry.
    stable = sweep(c, files, faults)
    files = Enum.reduce(faults, files, fn _, current -> next_file(current) end)
    concurrent = with_writer(c, fn -> sweep(c, files, faults) end)
    outcomes = stable ++ concurrent
    unknown = Enum.filter(outcomes, &match?({_, _, {:error, %Error{category: :outcome_unknown}}}, &1))
    assert Enum.any?(unknown, fn {_, applied, _} -> applied end)
    assert Enum.any?(outcomes, &match?({_, false, {:error, %Error{category: :unavailable}}}, &1))
  end

  test "the sessions of the temporary account are cut at every point", c do
    {defines, files} = records(c, c.files, @define)
    {runs, files} = records(c, files, @files)

    faults =
      for(cut <- cuts(1..defines), do: [{cut, @define}]) ++ for(cut <- cuts(1..runs), do: [{cut, @files}])

    outcomes = with_writer(c, fn -> sweep(c, files, faults) end)
    assert Enum.any?(outcomes, &match?({_, false, {:error, %Error{category: :unavailable}}}, &1))
  end

  test "the server goes silent: the call ends, and the hold with it", c do
    {total, files} = records(c, c.files, @holder)
    {runs, files} = records(c, files, @files)

    # The swap is a few records before the end, and the writer can move it on by
    # one. The last record is the goodbye, which nothing waits for.
    faults =
      for(
        k <- [4, 8, 12, div(total, 2)] ++ Enum.to_list((total - 12)..(total - 1)//3),
        do: [{{:blackhole, k}, @holder}]
      ) ++
        for k <- 1..runs//4, do: [{{:blackhole, k}, @files}]

    # Every point must be reached within the time limit. A migration here takes
    # under 0.1 s on a laptop and close to 1 s on a CI runner, under the writer.
    outcomes = with_writer(c, fn -> sweep(c, files, faults, timeout: 3_000) end)
    assert Enum.any?(outcomes, &match?({_, false, {:error, %Error{category: :timeout}}}, &1))
    assert Enum.any?(outcomes, &match?({_, true, {:ok, _}}, &1))
  end

  describe "the hold is lost while a file is still running" do
    defp busy(c, caller) do
      files =
        c.files ++
          [{"0001", "INSERT INTO ledger (file) VALUES ('0001'); ALTER TABLE ledger ADD c0001 INT;" <> slow()}]

      caller.(fn -> MarionetteDB.migrate(c.db, c.good, files) end)
      [session, account, _] = wait_for(fn -> running_file(c.name) end)
      {files, session, account}
    end

    defp alive?(session),
      do: one!("SELECT COUNT(*) FROM information_schema.processlist WHERE ID = #{session}") == 1

    # Everything after the loss: the database is open and correct, also while stale
    # work is still going on (`stale?`), and can be migrated again as soon as the
    # interrupted call has given up the migration lock. A call whose holding
    # session was killed under it finds that out when its file ends, which here
    # is at the migration's time limit: until then it keeps the lock.
    defp recover(c, session, account, stale?) do
      wait_for(fn -> holder(c.name) == nil end)
      if stale?, do: assert(alive?(session), "the file's session should still have been busy")
      other = Context.new(VDB.Node2, tenant_id: c.good.tenant_id)
      assert {:ok, _} = MarionetteDB.query(c.db, other, "INSERT INTO log VALUES (1)")
      if stale?, do: assert(alive?(session))

      # A clean retry, from another node, with files that can finish.
      files = next_file(c.files)
      assert {:ok, %{applied: ["0001"]}} = repeat(c, other, files, 3_200)
      assert effects(c, "0001") == {1, 1}
      assert one!("SELECT COUNT(*) FROM `#{c.name}`.log") == 1
      # The stale session was ended and what it was working on is gone.
      wait_for(fn -> not alive?(session) end)
      assert leftovers(c.name) == []
      assert_raise RuntimeError, ~r/1141/, fn -> root!("SHOW GRANTS FOR '#{account}'@'%'") end
      {other, files}
    end

    defp steady(c, other, files) do
      before = root!("CHECKSUM TABLE `#{c.name}`.ledger, `#{c.name}`.log, `#{c.name}`.slow_log").rows
      Process.sleep(1_000)
      assert root!("CHECKSUM TABLE `#{c.name}`.ledger, `#{c.name}`.log, `#{c.name}`.slow_log").rows == before
      assert {:ok, %{applied: []}} = MarionetteDB.migrate(c.db, other, files)
      assert {:ok, _} = MarionetteDB.query(c.db, c.good, "INSERT INTO log VALUES (2)")
    end

    test "because its session was killed", c do
      test = self()

      {_, session, account} =
        busy(c, fn run -> spawn(fn -> send(test, {:answer, run.()}) end) end)

      root!("KILL CONNECTION #{holder(c.name)}")
      {other, files} = recover(c, session, account, true)
      # The interrupted call held a different file of that name, and says so rather
      # than claim it. It answered before the retry could run: at its time limit.
      assert_receive {:answer, {:error, %Error{category: category}}}, 20_000
      assert category in [:unavailable, :outcome_unknown, :timeout]
      steady(c, other, files)
    end

    test "because the calling process was killed", c do
      test = self()

      {_, session, account} =
        busy(c, fn run -> send(test, {:caller, spawn(fn -> run.() end)}) end)

      assert_receive {:caller, pid}
      Process.exit(pid, :kill)
      # Here both sockets close, and the server ends a statement whose client is gone.
      {other, files} = recover(c, session, account, false)
      steady(c, other, files)
    end
  end

  # The swap is made and its answer lost. The session that settles it takes the
  # migration lock, and then the server goes silent. Cancelling goes to `canceller`.
  defmodule SilentSettle do
    alias MarionetteDB.Adapter.MariaDB

    def migrate(%{host: host}, name, plan, ready, options, connected) do
      {:ok, [_], _} = MariaDB.migrate(host, name, plan, ready, options, connected)
      {:error, %{phase: :swap, error: {:network, :closed}}}
    end

    def settle_migration(%{silenced: silenced, test: test}, name, wait, connected) do
      MariaDB.settle_migration(silenced, name, wait, fn id ->
        send(test, {:settling, id})
        connected.(id)
      end)
    end

    def cancel(%{canceller: canceller}, id, what), do: MariaDB.cancel(canceller, id, what)
  end

  # The settling connection's record that asks for the migration lock, after
  # three for the login and one for the session's settings. The test checks the
  # silent session does hold the lock.
  @lock_record 5

  # Runs a migration whose swap answer is lost and whose settling session goes
  # silent once it holds the lock; cancelling goes through `canceller`.
  defp settle_silently(c, files, canceller), do: Task.async(settling(c, files, canceller))

  defp settling(c, files, canceller) do
    {file, _} = List.last(files)
    node = Instance.fetch!(VDB.MigrateFault)
    host = %{host: Instance.fetch!(VDB.Test).host, silenced: node.host, test: self(), canceller: canceller}
    instance = %{node | adapter: SilentSettle, host: host}
    {:ok, parsed} = MarionetteDB.Migrations.parse(files, node.policy)
    limits = %{timeout_ms: 10_000, cancel_grace_ms: 300, max_rows: 100, max_result_bytes: 4096}
    record = record(VDB.Test, c.db)
    FaultProxy.arm(c.proxy, {:blackhole, @lock_record})
    fn -> MarionetteDB.Migrator.run(instance, record, parsed, [file], limits) end
  end

  # A cancel's records: the login, the KILL and the goodbye. Returns the KILL's.
  defp kill_record(c, node) do
    FaultProxy.arm(c.proxy, :count)
    :ok = MarionetteDB.Adapter.MariaDB.cancel(node.host, 2_000_000_000, :query)
    assert_receive {:fault_proxy, :records, records}, 5_000
    records - 1
  end

  # Waits for a task to start under `tasks` that is not one of `seen`.
  defp next_task(tasks, seen),
    do: wait_for(fn -> Enum.find(Task.Supervisor.children(tasks), &(&1 not in seen)) end, 1_500)

  test "the settling session goes silent holding the migration lock: the call ends, and the lock with it",
       c do
    files = next_file(c.files)
    {file, _} = List.last(files)
    task = settle_silently(c, files, Instance.fetch!(VDB.Test).host)

    started = System.monotonic_time(:millisecond)
    # The silent session holds the lock, so nobody else may migrate meanwhile.
    assert_receive {:settling, silent}, 15_000
    wait_for(fn -> holder(c.name) == silent end)
    more = next_file(files)
    assert {:error, %Error{category: :busy}} = MarionetteDB.migrate(c.db, c.good, more, timeout: 1_000)

    assert {:error, %Error{category: :outcome_unknown}} = Task.await(task, 30_000)
    assert System.monotonic_time(:millisecond) - started < 15_000
    assert_receive {:fault_proxy, :records, @lock_record}, 5_000
    assert holder(c.name) == nil
    refute one!("SELECT COUNT(*) FROM information_schema.processlist WHERE ID = #{silent}") == 1

    # The swap was made; the next call finds it so at once.
    assert applied?(c, file)
    assert {:ok, %{applied: []}} = MarionetteDB.migrate(c.db, c.good, files)
    assert effects(c, file) == {1, 1}
    # And nothing is left holding it.
    {last, _} = List.last(more)
    assert {:ok, %{applied: [^last]}} = MarionetteDB.migrate(c.db, c.good, more)
    assert leftovers(c.name) == []
  end

  test "the canceller goes silent too: the call still ends, and closing the session frees the lock", c do
    files = next_file(c.files)
    {file, _} = List.last(files)
    node = Instance.fetch!(VDB.MigrateFault)
    kill = kill_record(c, node)
    task = settle_silently(c, files, node.host)
    # KILL QUERY, then KILL CONNECTION: neither reaches the server, nor is answered.
    FaultProxy.arm(c.proxy, {:silence, kill})
    FaultProxy.arm(c.proxy, {:silence, kill})

    started = System.monotonic_time(:millisecond)
    assert_receive {:settling, silent}, 15_000
    wait_for(fn -> holder(c.name) == silent end)

    # The settling limit is 13 s; each request to the canceller gets 300 ms.
    assert {:error, %Error{category: :outcome_unknown}} = Task.await(task, 30_000)
    assert System.monotonic_time(:millisecond) - started < 15_000
    assert_receive {:fault_proxy, :records, @lock_record}, 5_000
    assert_receive {:fault_proxy, :records, ^kill}, 5_000
    assert_receive {:fault_proxy, :records, ^kill}, 5_000

    # No KILL arrived. Closing the silent session's socket is what ends it, and its lock.
    wait_for(fn -> holder(c.name) == nil end, 200)
    refute one!("SELECT COUNT(*) FROM information_schema.processlist WHERE ID = #{silent}") == 1

    assert applied?(c, file)
    more = next_file(files)
    {last, _} = List.last(more)
    assert {:ok, %{applied: [^last]}} = MarionetteDB.migrate(c.db, c.good, more)
    assert effects(c, last) == {1, 1}
    assert leftovers(c.name) == []
  end

  # The caller bounds each request to the canceller, so a canceller must bound
  # itself when the caller is killed mid-request, or it and its socket are left behind.
  for {what, n} <- [{"KILL QUERY", 1}, {"KILL CONNECTION", 2}] do
    test "the caller is killed during a silent #{what}: the canceller still ends, and its socket", c do
      files = next_file(c.files)
      {file, _} = List.last(files)
      node = Instance.fetch!(VDB.MigrateFault)
      kill = kill_record(c, node)
      at_rest = Task.Supervisor.children(node.tasks)
      caller = spawn(settling(c, files, node.host))
      FaultProxy.arm(c.proxy, {:silence, kill})
      FaultProxy.arm(c.proxy, {:silence, kill})

      assert_receive {:settling, silent}, 15_000
      wait_for(fn -> holder(c.name) == silent end)
      settler = Task.Supervisor.children(node.tasks) -- at_rest

      # The settling limit is 13 s; then KILL QUERY, and 300 ms later KILL CONNECTION.
      [canceller | _] =
        Enum.reduce(1..unquote(n), at_rest ++ settler, fn _, seen -> [next_task(node.tasks, seen) | seen] end)

      # Let it log in and send its KILL, which the proxy swallows, then kill the caller.
      Process.sleep(100)
      assert Process.alive?(canceller)
      Process.exit(caller, :kill)

      # Within its 300 ms the canceller is gone, and its socket closed: both silenced
      # sockets close. The other is the KILL QUERY's, or the watcher's KILL CONNECTION.
      ref = Process.monitor(canceller)
      assert_receive {:DOWN, ^ref, _, _, _}, 1_000
      assert_receive {:fault_proxy, :records, ^kill}, 1_000
      assert_receive {:fault_proxy, :records, ^kill}, 1_000
      wait_for(fn -> Task.Supervisor.children(node.tasks) == at_rest end, 100)

      # The silent session went with the caller, and its lock with it.
      wait_for(fn -> holder(c.name) == nil end, 200)
      refute one!("SELECT COUNT(*) FROM information_schema.processlist WHERE ID = #{silent}") == 1
      assert applied?(c, file)
      more = next_file(files)
      {last, _} = List.last(more)
      assert {:ok, %{applied: [^last]}} = MarionetteDB.migrate(c.db, c.good, more)
      assert effects(c, last) == {1, 1}
      assert leftovers(c.name) == []
    end
  end

  test "the file's own session is killed: nothing changes", c do
    files = c.files ++ [{"0001", slow()}]
    task = Task.async(fn -> MarionetteDB.migrate(c.db, c.good, files) end)
    [session, _, _] = wait_for(fn -> running_file(c.name) end)
    root!("KILL CONNECTION #{session}")
    assert {:error, %Error{category: :unavailable, message: message}} = Task.await(task, 60_000)
    assert message =~ "othing was changed"
    assert leftovers(c.name) == []
    refute applied?(c, "0001")
  end

  # Restarts the server, so it runs only when asked: mix test --include server_crash
  @tag :server_crash
  test "the server is killed at any moment", c do
    answers =
      for round <- 1..40, reduce: [] do
        answers ->
          files = Enum.reduce(1..round, c.files, fn _, files -> next_file(files) end)
          task = Task.async(fn -> MarionetteDB.migrate(c.db, c.good, files) end)
          # A migration of this database takes roughly 50 to 100 ms, the swap being its last part.
          Process.sleep(15 + rem(round * 13, 120))
          {_, 0} = System.cmd("docker", ["kill", "-s", "KILL", container()])
          {_, 0} = System.cmd("docker", ["start", container()])

          wait_for(
            fn ->
              match?(
                {_, 0},
                System.cmd(
                  "docker",
                  ["exec", container(), "mariadb-admin", "-uroot", "-ptest-root", "-h127.0.0.1", "ping"],
                  stderr_to_stdout: true
                )
              )
            end,
            3_000
          )

          # The tests keep the registry on the same server; let its pool come back.
          wait_for(fn -> match?({:ok, _}, MarionetteDB.TestRepo.query("SELECT 1")) end, 3_000)
          result = Task.await(task, 60_000)
          {file, _} = List.last(files)
          label = "round #{round}"
          applied = applied?(c, file)
          assert effects(c, file) == if(applied, do: {1, 1}, else: {0, 0}), "#{label}: half applied"

          case result do
            {:ok, _} -> assert applied
            {:error, %Error{category: :outcome_unknown}} -> :ok
            {:error, _} -> refute applied, "#{label}: #{inspect(result)}"
          end

          assert {:ok, _} = MarionetteDB.migrate(c.db, c.good, files)
          assert effects(c, file) == {1, 1}
          {:ok, _} = Reconciler.run(Instance.fetch!(VDB.Test))
          assert leftovers(c.name) == []
          [{applied, elem(result, 0)} | answers]
      end

    IO.puts("server killed 40 times: #{inspect(Enum.frequencies(answers))}")
  end
end
