# Repeats the heaviest noisy-neighbour phase and prints the actual error messages each side received.
import Bench
start()
all = tenants(64)
{victims, abusers} = Enum.split(all, 32)
errors = :ets.new(:errors, [:public, :bag])

note = fn who, result ->
  with {:error, %MarionetteDB.Error{} = e} <- result do
    :ets.insert(errors, {who, e.category, e.code, String.slice(e.message, 0, 110)})
  end

  result
end

ordinary = fn {ctx, db} ->
  note.(:ordinary, case :rand.uniform(3) do
    1 -> MarionetteDB.query(db, ctx, "SELECT id, k FROM t1 WHERE k = ?", ["a"])
    2 -> MarionetteDB.query(db, ctx, "SELECT * FROM t1")
    3 -> MarionetteDB.query(db, ctx, "INSERT INTO t2 (k, body) VALUES ('n', 'noise test')")
  end)
end

writes = [
  "CREATE TABLE IF NOT EXISTS junk (id INT PRIMARY KEY, v VARCHAR(200))",
  "INSERT IGNORE INTO junk SELECT seq, REPEAT('j', 200) FROM seq_1_to_1500000",
  "DELETE FROM junk",
  "ALTER TABLE junk FORCE"
]

pids =
  for {ctx, db} <- abusers do
    spawn(fn ->
      Stream.repeatedly(fn -> for sql <- writes, do: note.(:abuser, MarionetteDB.query(db, ctx, sql)) end)
      |> Stream.run()
    end)
  end

Process.sleep(3_000)
section("32 ordinary tenants beside 32 abusive writers, 60 s")
samples = load(victims, 60, 200, ordinary)
Enum.each(pids, &Process.exit(&1, :kill))
line("ordinary tenants:", summary(samples))

for {who, rows} <- Enum.group_by(:ets.tab2list(errors), &elem(&1, 0)) do
  IO.puts("\n  #{who}:")

  for {{_, category, code, message}, n} <- Enum.frequencies(rows) |> Enum.sort_by(&(-elem(&1, 1))) do
    IO.puts("    #{String.pad_leading(Integer.to_string(n), 4)} x #{category} (#{inspect(code)}): #{message}")
  end
end

Process.sleep(12_000)
for {ctx, db} <- abusers do
  {:ok, _} = MarionetteDB.query(db, ctx, "DROP TABLE IF EXISTS junk")
end
