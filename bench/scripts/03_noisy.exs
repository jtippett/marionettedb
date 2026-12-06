# Abusive tenants working through the gateway (prepared statements and server cursors, as in production),
# and their effect on ordinary tenants.
import Bench
start()
seconds = String.to_integer(System.get_env("SECONDS", "20"))
all = tenants(64)
{victims, abusers} = Enum.split(all, 32)

# Ordinary work: an indexed read, a read of a whole small table with a TEXT column
# (which the server materializes on disk for the cursor), and an insert.
ordinary = fn {ctx, db} ->
  case :rand.uniform(3) do
    1 -> MarionetteDB.query(db, ctx, "SELECT id, k FROM t1 WHERE k = ?", ["a"])
    2 -> MarionetteDB.query(db, ctx, "SELECT * FROM t1")
    3 -> MarionetteDB.query(db, ctx, "INSERT INTO t2 (k, body) VALUES ('n', 'noise test')")
  end
end

abuse = %{
  cpu: ["SELECT COUNT(*) FROM seq_1_to_40000 a JOIN seq_1_to_40000 b ON a.seq <> b.seq"],
  # A result of about 1.5 GB: the cursor has to spill it to temporary space before the first row is fetched.
  spill: ["SELECT seq, REPEAT('x', 500) AS r FROM seq_1_to_3000000"],
  sort: ["SELECT COUNT(*) FROM (SELECT DISTINCT CONCAT(seq, REPEAT('x', 500)) r FROM seq_1_to_3000000) t"],
  write: [
    "CREATE TABLE IF NOT EXISTS junk (id INT PRIMARY KEY, v VARCHAR(200))",
    "INSERT IGNORE INTO junk SELECT seq, REPEAT('j', 200) FROM seq_1_to_1500000",
    "DELETE FROM junk",
    "ALTER TABLE junk FORCE"
  ]
}

run = fn label, count, kind ->
  parent = self()

  pids =
    for {{ctx, db}, i} <- Enum.with_index(Enum.take(abusers, count)) do
      spawn(fn ->
        k = if kind == :mixed, do: Enum.at([:cpu, :spill, :sort, :write], rem(i, 4)), else: kind

        Stream.repeatedly(fn ->
          for sql <- abuse[k], do: send(parent, {:abuse, outcome(MarionetteDB.query(db, ctx, sql))})
        end)
        |> Stream.run()
      end)
    end

  if pids != [], do: Process.sleep(3_000)
  samples = load(victims, seconds, 200, ordinary)
  Enum.each(pids, &Process.exit(&1, :kill))

  outcomes =
    Stream.repeatedly(fn ->
      receive do
        {:abuse, o} -> o
      after
        0 -> nil
      end
    end)
    |> Enum.take_while(& &1)
    |> Enum.frequencies()

  line(label, summary(samples))
  if pids != [], do: line("", "abusers saw #{inspect(outcomes)}")
  # Let killed statements wind down before the next phase.
  if pids != [], do: Process.sleep(12_000)
end

section("32 ordinary tenants at 5 requests per second each, #{seconds} s per phase")
run.("no abuse:", 0, :cpu)

for count <- [8, 16, 32], kind <- [:cpu, :spill, :sort, :write, :mixed] do
  run.("#{count} abusers, #{kind}:", count, kind)
end

Process.sleep(12_000)

for {ctx, db} <- abusers do
  {:ok, _} = MarionetteDB.query(db, ctx, "DROP TABLE IF EXISTS junk")
end
