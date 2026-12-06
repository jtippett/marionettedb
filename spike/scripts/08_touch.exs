# First-touch latency for random tenants. Usage: mix run scripts/08_touch.exs LABEL [N]
import Spike
[label | rest] = System.argv()
n = case rest do [x] -> String.to_integer(x); _ -> 300 end
names = "results/tenants.txt" |> File.read!() |> String.split("\n", trim: true)
one = fn name ->
  {us, _} = :timer.tc(fn ->
    {:ok, cl} = login(tenant_opts(name))
    {:ok, _} = MyXQL.Client.com_query(cl, "SELECT COUNT(*) FROM t3")
    logout(cl)
  end)
  us
end
seq = names |> Enum.take_random(n) |> Enum.map(one)
IO.puts("  #{label}, sequential:      #{percentiles(seq)}")
par = names |> Enum.take_random(n * 4) |> Task.async_stream(one, max_concurrency: 32, timeout: 120_000) |> Enum.map(fn {:ok, us} -> us end)
IO.puts("  #{label}, 32 in parallel:  #{percentiles(par)}")
