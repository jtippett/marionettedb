# Request latency through the gateway at increasing numbers of concurrently active databases.
import Bench
alias MarionetteDB.Adapter.MariaDB.Conn
start()
seconds = String.to_integer(System.get_env("SECONDS", "15"))
all = tenants(1000)
instance = MarionetteDB.Instance.fetch!(instance())
read = fn {ctx, db} -> MarionetteDB.query(db, ctx, "SELECT id, k, body FROM t1 WHERE k = ?", ["a"]) end
write = fn {ctx, db} -> MarionetteDB.query(db, ctx, "INSERT INTO t2 (k, body) VALUES (?, ?)", ["n", "latency test"]) end

# The same read with no gateway: log in as the tenant, prepare, execute, fetch, close.
raw = fn {_ctx, db} ->
  {:ok, record} = MarionetteDB.Instance.registry(instance, :fetch_by_id, [db.id])
  secret = elem(MarionetteDB.Instance.secret(instance, record), 1)

  fn _ ->
    case Conn.connect(instance.host, record.physical_name, secret, record.physical_name) do
      {:ok, conn} ->
        result = Conn.run(conn, "SELECT id, k, body FROM t1 WHERE k = ?", ["a"], %{max_rows: 1000, max_result_bytes: 2_097_152})
        Conn.close(conn)
        result

      {:error, e} ->
        {:error, e}
    end
  end
end

connect_only = fn {_ctx, db} ->
  {:ok, record} = MarionetteDB.Instance.registry(instance, :fetch_by_id, [db.id])
  secret = elem(MarionetteDB.Instance.secret(instance, record), 1)

  fn _ ->
    with {:ok, conn} <- Conn.connect(instance.host, record.physical_name, secret, record.physical_name) do
      Conn.close(conn)
      {:ok, :connected}
    end
  end
end

rate = fn samples -> "#{round(length(samples) / seconds)} req/s" end

section("Paced load: each active database sends 2 requests per second (#{seconds} s each)")
for p <- [64, 256, 1000] do
  active = Enum.take(all, p)
  s = load(active, seconds, 500, read)
  line("#{p} active, read:", summary(s) <> "  " <> rate.(s))
  s = load(active, seconds, 500, write)
  line("#{p} active, insert:", summary(s) <> "  " <> rate.(s))
end

section("Saturation: each active database sends its next request as soon as the last returns")
for p <- [1, 8, 64, 256] do
  active = Enum.take(all, p)
  s = load(active, seconds, nil, read)
  line("#{p} active, read through gateway:", summary(s) <> "  " <> rate.(s))
  funs = Enum.map(active, raw)
  s = load(funs, seconds, nil, fn f -> f.(nil) end)
  line("#{p} active, same read, no gateway:", summary(s) <> "  " <> rate.(s))
  funs = Enum.map(active, connect_only)
  s = load(funs, seconds, nil, fn f -> f.(nil) end)
  line("#{p} active, login and logout only:", summary(s) <> "  " <> rate.(s))
end
