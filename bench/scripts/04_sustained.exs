# A sustained mixed workload with background maintenance running, reported minute by minute.
import Bench
minutes = String.to_integer(System.get_env("MINUTES", "10"))
active = String.to_integer(System.get_env("ACTIVE", "500"))
start(maintenance_interval_ms: 30_000)
all = tenants(active, 100)

work = fn {ctx, db} ->
  case :rand.uniform(100) do
    n when n <= 70 ->
      MarionetteDB.query(db, ctx, "SELECT id, k, body FROM t1 WHERE k = ?", ["a"])

    n when n <= 85 ->
      MarionetteDB.query(db, ctx, "INSERT INTO t3 (k, body) VALUES (?, ?)", ["s", String.duplicate("sustained ", 20)])

    n when n <= 93 ->
      MarionetteDB.transaction(db, ctx, [
        {"INSERT INTO t4 (k, body) VALUES ('tx', 'first')", []},
        {"UPDATE t4 SET body = 'second' WHERE k = 'tx' ORDER BY id DESC LIMIT 1", []}
      ])

    n when n <= 98 ->
      MarionetteDB.query(db, ctx, "SELECT COUNT(*), MAX(id) FROM t3")

    99 ->
      MarionetteDB.describe(db, ctx)

    100 ->
      MarionetteDB.query(db, ctx, "DELETE FROM t3 ORDER BY id LIMIT 50")
  end
end

server_rss = fn ->
  case System.cmd("podman", ~w(stats --no-stream --format {{.MemUsage}} vdb-spike), stderr_to_stdout: true) do
    {out, 0} -> out |> String.split("/") |> hd() |> String.trim()
    _ -> "?"
  end
end

section("#{active} active databases at 2 requests per second each, #{minutes} minutes, maintenance every 30 s")

for minute <- 1..minutes do
  samples = load(all, 60, 500, work)
  mem = :erlang.memory()

  line(
    "minute #{minute}:",
    summary(samples) <>
      "  BEAM #{div(mem[:total], 1_048_576)} MiB (binaries #{div(mem[:binary], 1_048_576)})  " <>
      "processes #{:erlang.system_info(:process_count)}  server #{server_rss.()}"
  )
end
