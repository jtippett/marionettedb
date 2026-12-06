# Noisy neighbours: latency of ordinary tenants with and without abusive tenants on the same server.
import Spike
names = "results/tenants.txt" |> File.read!() |> String.split("\n", trim: true)
{normal, rest} = names |> Enum.shuffle() |> Enum.split(32)
abusers = Enum.take(rest, 16)
request = fn name ->
  {us, _} = :timer.tc(fn ->
    {:ok, cl} = login(tenant_opts(name))
    {:ok, _} = MyXQL.Client.com_query(cl, "SELECT * FROM t1 WHERE k = 'a'")
    {:ok, _} = MyXQL.Client.com_query(cl, "INSERT INTO t2 (k, body) VALUES ('n', 'noise test')")
    logout(cl)
  end)
  us
end
measure = fn label ->
  lat = normal |> Task.async_stream(fn n -> for _ <- 1..60 do Process.sleep(20); request.(n) end end, max_concurrency: 32, timeout: 300_000) |> Enum.flat_map(fn {:ok, l} -> l end)
  IO.puts("  #{String.pad_trailing(label, 46)} #{percentiles(lat)}")
end
abuse = fn kind ->
  sqls = %{
    cpu: ["SELECT COUNT(*) FROM seq_1_to_40000 a JOIN seq_1_to_40000 b ON a.seq <> b.seq"],
    spill: ["SELECT COUNT(*) FROM (SELECT DISTINCT CONCAT(seq, REPEAT('x', 500)) r FROM seq_1_to_3000000) t"],
    write: ["CREATE TABLE IF NOT EXISTS junk (id INT PRIMARY KEY, v VARCHAR(200))", "INSERT IGNORE INTO junk SELECT seq, REPEAT('j', 200) FROM seq_1_to_1500000", "DELETE FROM junk", "ALTER TABLE junk FORCE"]
  }
  parent = self()
  pids = for {name, i} <- Enum.with_index(abusers) do
    spawn(fn ->
      k = if kind == :mixed, do: Enum.at([:cpu, :spill, :write], rem(i, 3)), else: kind
      loop = fn loop ->
        try do
          {:ok, cl} = login(tenant_opts(name))
          for s <- sqls[k], do: MyXQL.Client.com_query(cl, s)
          logout(cl)
        rescue _ -> Process.sleep(100)
        catch _, _ -> Process.sleep(100)
        end
        loop.(loop)
      end
      send(parent, :started)
      loop.(loop)
    end)
  end
  Process.sleep(3000)
  pids
end
IO.puts("### noisy neighbours at #{length(names)} databases: 32 ordinary tenants, 16 abusive tenants (each limited to 1 connection, 10 s statements)\n")
measure.("baseline, no abuse:")
for kind <- [:cpu, :spill, :write, :mixed] do
  pids = abuse.(kind)
  measure.("16 abusers, #{kind}:")
  Enum.each(pids, &Process.exit(&1, :kill))
  Process.sleep(11_000)
end
root = open(root_opts())
for n <- abusers, do: MyXQL.query(root, "DROP TABLE IF EXISTS `#{n}`.junk", [], timeout: 120_000)
