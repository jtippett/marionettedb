import Spike
text = [query_type: :text]
root = open(root_opts())
a = provision(root, new_name())
section("5. Cost of connecting per request")
loop = fn n, fun -> for _ <- 1..n do {us, _} = :timer.tc(fun); us end end
one = fn opts -> fn ->
  {:ok, cl} = MyXQL.Client.connect(opts)
  {:ok, _} = MyXQL.Client.com_query(cl, "SELECT 1")
  logout(cl)
end end
Process.sleep(200)
IO.puts("  TLS, tenant account, connect + SELECT 1 + close:   #{percentiles(loop.(500, one.(tenant_opts(a))))}")
IO.puts("  no TLS, root, connect + SELECT 1 + close:          #{percentiles(loop.(500, one.(base(false) ++ [username: "root", password: "spike-root"])))}")
{:ok, warm} = login(base() ++ [username: "root", password: "spike-root"])
IO.puts("  already-open connection, SELECT 1 only:            #{percentiles(loop.(500, fn -> {:ok, _} = MyXQL.Client.com_query(warm, "SELECT 1") end))}")
logout(warm)
IO.puts("  TLS, full MyXQL.start_link pool of 1 + query:      #{percentiles(loop.(200, fn -> p = open(tenant_opts(a)); MyXQL.query!(p, "SELECT 1"); close(p) end))}")
tenants = for _ <- 1..64, do: provision(root, new_name())
for conc <- [16, 64] do
  {us, lat} = :timer.tc(fn ->
    tenants |> Enum.take(conc) |> Task.async_stream(fn tn -> loop.(100, one.(tenant_opts(tn))) end, max_concurrency: conc, timeout: 120_000) |> Enum.flat_map(fn {:ok, l} -> l end)
  end)
  IO.puts("  #{conc} tenants in parallel, TLS connect-per-request:  #{percentiles(lat)}  throughput=#{round(length(lat) / (us / 1_000_000))}/s")
end

for n <- [a | tenants] do
  MyXQL.query!(root, "DROP DATABASE IF EXISTS `#{n}`", [], text)
  MyXQL.query!(root, "DROP USER IF EXISTS '#{n}'@'127.0.0.1'", [], text)
end
IO.puts("\ndone")
