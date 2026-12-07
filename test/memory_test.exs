defmodule MarionetteDB.MemoryTest do
  @moduledoc """
  Results over the byte limit must not be assembled in memory first. These watch the whole VM's
  binary memory, so they run on their own, not beside the asynchronous tests.
  """
  use ExUnit.Case, async: false

  import MarionetteDB.TestSupport
  alias MarionetteDB.{Context, Result}

  setup do
    ctx = Context.new(VDB.Tight, tenant_id: unique("tenant"))
    {:ok, db} = MarionetteDB.open(ctx, "t", create: true)
    %{ctx: ctx, db: db}
  end

  describe "bounded results" do
    test "small rows followed by huge ones cannot blow past the limit in memory", %{ctx: ctx, db: db} do
      {:ok, _} = MarionetteDB.query(db, ctx, "CREATE TABLE wide (id INT PRIMARY KEY, body LONGTEXT)")
      {:ok, _} = MarionetteDB.query(db, ctx, "INSERT INTO wide SELECT seq, 'small' FROM seq_1_to_20")

      for i <- 21..40 do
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
      # 20 rows of 3 MB, 60 MB, were available. One at a time is fetched, and the first ends the read.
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
  end
end
