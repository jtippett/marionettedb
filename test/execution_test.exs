defmodule MarionetteDB.ExecutionTest do
  @moduledoc "Deadlines, cancellation, bounded results, concurrency and unknown outcomes, on an instance with tight limits."
  use ExUnit.Case, async: true

  import MarionetteDB.TestSupport
  alias MarionetteDB.{Context, Error, Result}

  setup do
    ctx = Context.new(VDB.Tight, tenant_id: unique("tenant"))
    {:ok, db} = MarionetteDB.open(ctx, "t", create: true)
    %{ctx: ctx, db: db, name: record(VDB.Tight, db).physical_name}
  end

  defp sessions(name),
    do:
      root!("SELECT COUNT(*) FROM information_schema.processlist WHERE user = '#{name}'").rows |> hd() |> hd()

  defp ms(fun) do
    started = System.monotonic_time(:millisecond)
    result = fun.()
    {result, System.monotonic_time(:millisecond) - started}
  end

  describe "deadlines" do
    test "a slow read is stopped on the server and reported as a timeout", %{ctx: ctx, db: db, name: name} do
      slow = "SELECT COUNT(*) FROM seq_1_to_100000 a JOIN seq_1_to_100000 b ON a.seq <> b.seq"
      {result, elapsed} = ms(fn -> MarionetteDB.query(db, ctx, slow) end)
      assert {:error, %Error{category: :timeout}} = result
      assert elapsed in 900..2_500
      assert sessions(name) == 0
      assert {:ok, %Result{rows: [[1]]}} = MarionetteDB.query(db, ctx, "SELECT 1")
    end

    test "a caller may shorten the deadline but not lengthen it", %{ctx: ctx, db: db} do
      slow = "SELECT COUNT(*) FROM seq_1_to_100000 a JOIN seq_1_to_100000 b ON a.seq <> b.seq"
      {result, elapsed} = ms(fn -> MarionetteDB.query(db, ctx, slow, [], timeout: 200) end)
      assert {:error, %Error{category: :timeout}} = result
      assert elapsed < 900
      {result, elapsed} = ms(fn -> MarionetteDB.query(db, ctx, slow, [], timeout: 60_000) end)
      assert {:error, %Error{category: :timeout}} = result
      assert elapsed < 2_500
    end

    test "a slow write is rolled back when the server confirms the interruption", %{
      ctx: ctx,
      db: db,
      name: name
    } do
      {:ok, _} = MarionetteDB.query(db, ctx, "CREATE TABLE big (id INT PRIMARY KEY, v VARCHAR(200))")

      result =
        MarionetteDB.query(db, ctx, "INSERT INTO big SELECT seq, REPEAT('x', 200) FROM seq_1_to_20000000")

      assert {:error, %Error{category: category}} = result
      assert category in [:timeout, :outcome_unknown]
      # Wait for any rollback to finish, then check nothing was applied.
      Enum.find(1..100, fn _ -> sessions(name) == 0 || (Process.sleep(100) && false) end)

      assert {:ok, %Result{rows: [[0]]}} =
               MarionetteDB.query(db, ctx, "SELECT COUNT(*) FROM big", [], timeout: 1_000)
    end

    test "a transaction that runs out of time is not committed", %{ctx: ctx, db: db} do
      {:ok, _} = MarionetteDB.query(db, ctx, "CREATE TABLE t (id INT PRIMARY KEY)")

      result =
        MarionetteDB.transaction(db, ctx, [
          {"INSERT INTO t VALUES (1)", []},
          {"SELECT COUNT(*) FROM seq_1_to_100000 a JOIN seq_1_to_100000 b ON a.seq <> b.seq", []}
        ])

      assert {:error, %Error{category: :timeout, message: message}} = result
      assert message =~ "rolled back"
      assert {:ok, %Result{rows: [[0]]}} = MarionetteDB.query(db, ctx, "SELECT COUNT(*) FROM t")
    end
  end

  describe "bounded results" do
    test "rows beyond the limit are cut off and flagged, without buffering the whole result", %{
      ctx: ctx,
      db: db
    } do
      :erlang.garbage_collect()
      before = :erlang.memory(:total)

      assert {:ok, %Result{num_rows: 100, truncated: true, rows: rows}} =
               MarionetteDB.query(db, ctx, "SELECT seq, REPEAT('x', 100) FROM seq_1_to_200000")

      assert hd(rows) == [1, String.duplicate("x", 100)]
      assert :erlang.memory(:total) - before < 50 * 1_048_576
    end

    test "a result under the limit is complete and not flagged", %{ctx: ctx, db: db} do
      assert {:ok, %Result{num_rows: 100, truncated: false}} =
               MarionetteDB.query(db, ctx, "SELECT seq FROM seq_1_to_100")

      assert {:ok, %Result{num_rows: 0, truncated: false, rows: []}} =
               MarionetteDB.query(db, ctx, "SELECT seq FROM seq_1_to_100 WHERE seq < 0")
    end

    test "a caller may lower the row limit but not raise it", %{ctx: ctx, db: db} do
      assert {:ok, %Result{num_rows: 5, truncated: true}} =
               MarionetteDB.query(db, ctx, "SELECT seq FROM seq_1_to_50", [], max_rows: 5)

      assert {:ok, %Result{num_rows: 100, truncated: true}} =
               MarionetteDB.query(db, ctx, "SELECT seq FROM seq_1_to_500", [], max_rows: 10_000)
    end

    test "the byte limit cuts wide rows short", %{ctx: ctx, db: db} do
      assert {:ok, %Result{num_rows: n, truncated: true, rows: rows}} =
               MarionetteDB.query(db, ctx, "SELECT REPEAT('y', 50000) FROM seq_1_to_50")

      assert n in 1..4
      assert :erlang.external_size(rows) <= 200_000
    end

    test "small rows followed by huge ones cannot blow past the limit in memory", %{ctx: ctx, db: db} do
      {:ok, _} = MarionetteDB.query(db, ctx, "CREATE TABLE wide (id INT PRIMARY KEY, body LONGTEXT)")
      {:ok, _} = MarionetteDB.query(db, ctx, "INSERT INTO wide SELECT seq, 'small' FROM seq_1_to_20")

      for i <- 21..60 do
        {:ok, _} = MarionetteDB.query(db, ctx, "INSERT INTO wide VALUES (?, REPEAT('w', 3000000))", [i])
      end

      # The work happens in another process, so watch the whole VM's binary memory.
      parent = self()

      watcher =
        spawn_link(fn ->
          Stream.repeatedly(fn ->
            Process.sleep(2)
            :erlang.memory(:binary)
          end)
          |> Enum.reduce_while(0, fn bytes, peak ->
            receive do
              :stop -> {:halt, send(parent, {:peak, max(peak, bytes)})}
            after
              0 -> {:cont, max(peak, bytes)}
            end
          end)
        end)

      :erlang.garbage_collect()
      before = :erlang.memory(:binary)

      assert {:ok, %Result{num_rows: 20, truncated: true}} =
               MarionetteDB.query(db, ctx, "SELECT id, body FROM wide ORDER BY id")

      send(watcher, :stop)
      assert_receive {:peak, peak}
      # 40 rows of 3 MB were available. One at a time is fetched, and the first ends the read.
      assert peak - before < 24_000_000, "binary memory grew by #{div(peak - before, 1_048_576)} MiB"
    end

    test "one row of many large values is dropped as it arrives, not assembled", %{ctx: ctx, db: db} do
      # Each value is under max_allowed_packet; the row is 36 MB and the limit 200 kB.
      columns = Enum.map_join(1..12, ", ", &"REPEAT('r', 3000000) AS c#{&1}")
      parent = self()

      watcher =
        spawn_link(fn ->
          Stream.repeatedly(fn ->
            Process.sleep(1)
            :erlang.memory(:binary)
          end)
          |> Enum.reduce_while(0, fn bytes, peak ->
            receive do
              :stop -> {:halt, send(parent, {:peak, max(peak, bytes)})}
            after
              0 -> {:cont, max(peak, bytes)}
            end
          end)
        end)

      :erlang.garbage_collect()
      before = :erlang.memory(:binary)

      assert {:ok, %Result{num_rows: 0, rows: [], truncated: true}} =
               MarionetteDB.query(db, ctx, "SELECT #{columns}")

      send(watcher, :stop)
      assert_receive {:peak, peak}
      assert peak - before < 16_000_000, "binary memory grew by #{div(peak - before, 1_048_576)} MiB"

      # The connection was left in step: the next request is unaffected.
      assert {:ok, %Result{rows: [[1]]}} = MarionetteDB.query(db, ctx, "SELECT 1")
    end

    test "a parameter the driver cannot send is refused before anything runs", %{ctx: ctx, db: db} do
      {:ok, _} = MarionetteDB.query(db, ctx, "CREATE TABLE nums (n DECIMAL(40,0))")

      assert {:error, %Error{category: :invalid_sql, message: message}} =
               MarionetteDB.query(db, ctx, "INSERT INTO nums VALUES (?), (?)", [
                 1,
                 1_180_591_620_717_411_303_424
               ])

      assert message =~ "parameter 2"

      assert {:error, %Error{category: :invalid_sql, message: message}} =
               MarionetteDB.transaction(db, ctx, [
                 {"INSERT INTO nums VALUES (1)", []},
                 {"INSERT INTO nums VALUES (?)", [1_180_591_620_717_411_303_424]}
               ])

      assert message =~ "rolled back"
      assert {:ok, %Result{rows: [[0]]}} = MarionetteDB.query(db, ctx, "SELECT COUNT(*) FROM nums")
    end

    test "a single value larger than the packet limit never arrives", %{ctx: ctx, db: db} do
      assert {:ok, %Result{rows: [[nil]], warnings: 1}} =
               MarionetteDB.query(db, ctx, "SELECT REPEAT('z', 50000000)")
    end
  end

  describe "one execution per database" do
    test "a second request waits briefly, then is told the database is busy", %{ctx: ctx, db: db} do
      slow =
        Task.async(fn ->
          MarionetteDB.query(
            db,
            ctx,
            "SELECT COUNT(*) FROM seq_1_to_100000 a JOIN seq_1_to_100000 b ON a.seq <> b.seq"
          )
        end)

      Process.sleep(150)
      {result, elapsed} = ms(fn -> MarionetteDB.query(db, ctx, "SELECT 1") end)
      assert {:error, %Error{category: :busy}} = result
      assert elapsed in 250..900
      Task.await(slow, 10_000)
    end

    test "short requests queue behind each other and all succeed", %{ctx: ctx, db: db} do
      {:ok, _} = MarionetteDB.query(db, ctx, "CREATE TABLE hits (id INT PRIMARY KEY AUTO_INCREMENT, n INT)")

      results =
        1..10
        |> Task.async_stream(fn i -> MarionetteDB.query(db, ctx, "INSERT INTO hits (n) VALUES (?)", [i]) end,
          max_concurrency: 10
        )
        |> Enum.map(fn {:ok, r} -> r end)

      assert Enum.all?(results, &match?({:ok, _}, &1))
      assert {:ok, %Result{rows: [[10]]}} = MarionetteDB.query(db, ctx, "SELECT COUNT(*) FROM hits")
    end
  end

  describe "lost responses" do
    test "a write whose session is killed mid-flight reports an unknown outcome and is not replayed", %{
      ctx: ctx,
      db: db,
      name: name
    } do
      {:ok, _} = MarionetteDB.query(db, ctx, "CREATE TABLE w (id INT PRIMARY KEY, v VARCHAR(200))")

      write =
        Task.async(fn ->
          MarionetteDB.query(db, ctx, "INSERT INTO w SELECT seq, REPEAT('x', 200) FROM seq_1_to_20000000")
        end)

      Process.sleep(300)
      root!("KILL USER '#{name}'")
      assert {:error, %Error{category: :outcome_unknown}} = Task.await(write, 10_000)
    end

    test "a read whose session is killed reports unavailable, not unknown", %{ctx: ctx, db: db, name: name} do
      read =
        Task.async(fn ->
          MarionetteDB.query(
            db,
            ctx,
            "SELECT COUNT(*) FROM seq_1_to_100000 a JOIN seq_1_to_100000 b ON a.seq <> b.seq"
          )
        end)

      Process.sleep(300)
      root!("KILL USER '#{name}'")
      assert {:error, %Error{category: :unavailable}} = Task.await(read, 10_000)
    end

    test "a transaction killed before COMMIT is reported as not applied", %{ctx: ctx, db: db, name: name} do
      {:ok, _} = MarionetteDB.query(db, ctx, "CREATE TABLE t (id INT PRIMARY KEY)")

      tx =
        Task.async(fn ->
          MarionetteDB.transaction(db, ctx, [
            {"INSERT INTO t VALUES (1)", []},
            {"SELECT COUNT(*) FROM seq_1_to_100000 a JOIN seq_1_to_100000 b ON a.seq <> b.seq", []}
          ])
        end)

      Process.sleep(300)
      root!("KILL USER '#{name}'")
      assert {:error, %Error{category: :unavailable, message: message}} = Task.await(tx, 10_000)
      assert message =~ "not applied"
      assert {:ok, %Result{rows: [[0]]}} = MarionetteDB.query(db, ctx, "SELECT COUNT(*) FROM t")
    end
  end

  describe "limits" do
    test "a tenant cannot exceed its database count", %{ctx: ctx} do
      assert {:ok, _} = MarionetteDB.open(ctx, "t2", create: true)
      assert {:ok, _} = MarionetteDB.open(ctx, "t3", create: true)
      assert {:error, %Error{category: :quota_exceeded}} = MarionetteDB.open(ctx, "t4", create: true)
    end

    test "a transaction cannot exceed its statement count", %{ctx: ctx, db: db} do
      statements = List.duplicate({"SELECT 1", []}, 4)
      assert {:error, %Error{category: :quota_exceeded}} = MarionetteDB.transaction(db, ctx, statements)
    end

    test "server-side spill and recursion limits surface as errors or bounded results", %{ctx: ctx, db: db} do
      spill = "SELECT COUNT(*) FROM (SELECT DISTINCT CONCAT(seq, REPEAT('x', 500)) r FROM seq_1_to_3000000) t"
      assert {:error, %Error{category: category}} = MarionetteDB.query(db, ctx, spill)
      assert category in [:quota_exceeded, :timeout]

      assert {:ok, %Result{rows: [[100_001]]}} =
               MarionetteDB.query(
                 db,
                 ctx,
                 "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r) SELECT MAX(n) FROM r"
               )
    end
  end

  describe "values the driver cannot represent" do
    test "are reported with a way round them, not as a crash" do
      ctx = Context.new(VDB.Test, tenant_id: unique("tenant"))
      {:ok, db} = MarionetteDB.open(ctx, "geo", create: true)
      {:ok, _} = MarionetteDB.query(db, ctx, "CREATE TABLE places (id INT PRIMARY KEY, at POINT, took TIME)")

      {:ok, _} =
        MarionetteDB.query(
          db,
          ctx,
          "INSERT INTO places VALUES (1, ST_GeomFromText('POINT(1 2)'), '-100:00:00')"
        )

      assert {:error, %Error{category: :invalid_sql, message: message}} =
               MarionetteDB.query(db, ctx, "SELECT at FROM places")

      assert message =~ "ST_AsText"
      assert {:error, %Error{category: :invalid_sql}} = MarionetteDB.query(db, ctx, "SELECT took FROM places")

      assert {:ok, %{rows: [["POINT(1 2)", "-100:00:00"]]}} =
               MarionetteDB.query(db, ctx, "SELECT ST_AsText(at), CAST(took AS CHAR) FROM places")

      assert {:error, %Error{category: :invalid_sql, message: "the transaction was rolled back" <> _}} =
               MarionetteDB.transaction(db, ctx, [
                 {"INSERT INTO places (id) VALUES (2)", []},
                 {"SELECT at FROM places", []}
               ])

      assert {:ok, %{rows: [[1]]}} = MarionetteDB.query(db, ctx, "SELECT COUNT(*) FROM places")
    end
  end
end
