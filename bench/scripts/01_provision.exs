# Provisions N databases through the library, on a server that already holds 50,000, and gives each 10 tables.
import Bench
n = String.to_integer(System.get_env("N", "2000"))
start(policy: [max_databases_per_tenant: 10])

section("Provisioning #{n} databases through MarionetteDB.open/3 (8 at a time)")
{total, results} =
  :timer.tc(fn ->
    1..n
    |> Task.async_stream(
      fn i ->
        ctx = context(i)
        {us, result} = :timer.tc(fn -> MarionetteDB.open(ctx, "main", create: true) end)
        {us, outcome(result)}
      end,
      max_concurrency: 8,
      timeout: 120_000
    )
    |> Enum.map(fn {:ok, r} -> r end)
  end)

line("create (reserve, create, grant, verify):", summary(results))
line("throughput:", "#{Float.round(n / (total / 1_000_000), 1)} databases/s")

section("Schema: 10 tables and 20 rows per database (16 at a time)")
tenants = tenants(n)

{total, results} =
  :timer.tc(fn ->
    tenants
    |> Task.async_stream(
      fn {ctx, db} ->
        ddl =
          for t <- 1..10 do
            {us, r} =
              :timer.tc(fn ->
                MarionetteDB.query(
                  db,
                  ctx,
                  "CREATE TABLE IF NOT EXISTS t#{t} (id INT PRIMARY KEY AUTO_INCREMENT, k VARCHAR(32), body TEXT, KEY (k))"
                )
              end)

            {us, outcome(r)}
          end

        {:ok, %{rows: [[count]]}} = MarionetteDB.query(db, ctx, "SELECT COUNT(*) FROM t1")

        if count == 0 do
          {:ok, _} =
            MarionetteDB.query(
              db,
              ctx,
              "INSERT INTO t1 (k, body) SELECT IF(seq % 4 = 0, 'a', CONCAT('k', seq)), REPEAT('memory ', 20) FROM seq_1_to_20"
            )
        end

        ddl
      end,
      max_concurrency: 16,
      timeout: 600_000
    )
    |> Enum.flat_map(fn {:ok, r} -> r end)
  end)

line("CREATE TABLE through the gateway:", summary(results))
line("total:", "#{Float.round(total / 1_000_000, 1)} s")
