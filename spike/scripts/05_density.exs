# Density run. Usage: mix run scripts/05_density.exs TARGET
# Provisions tenant databases (10 tables each) until TARGET exist, measuring at checkpoints.
# Resumable: tenant names are appended to results/tenants.txt.
import Spike
[target] = System.argv() |> Enum.map(&String.to_integer/1)
tables = 10
conc = 16
text = [query_type: :text]
Process.flag(:trap_exit, true)
{:ok, root} = MyXQL.start_link(root_opts() ++ [pool_size: conc + 4])
for sql <- ["CREATE USER IF NOT EXISTS 'vdb_reader'@'127.0.0.1' IDENTIFIED BY 'reader-pw' REQUIRE SSL",
            "GRANT SELECT ON `vdb%`.* TO 'vdb_reader'@'127.0.0.1'"], do: MyXQL.query!(root, sql, [], text)

names_file = "results/tenants.txt"
existing = if File.exists?(names_file), do: names_file |> File.read!() |> String.split("\n", trim: true), else: []
out = File.open!("results/05_density.txt", [:append])
log = fn line -> IO.puts(line); IO.puts(out, line) end
{:ok, metrics} = Agent.start_link(fn -> %{} end)
{:ok, known} = Agent.start_link(fn -> existing end)
rec = fn key, us -> Agent.update(metrics, &Map.update(&1, key, [us], fn l -> [us | l] end)) end
tc = fn key, fun -> {us, r} = :timer.tc(fun); rec.(key, us); r end
sh = fn cmd -> {o, _} = System.cmd("sh", ["-c", cmd]); String.trim(o) end
status = fn name -> MyXQL.query!(root, "SHOW GLOBAL STATUS LIKE '#{name}'", [], text).rows |> hd() |> Enum.at(1) end
q! = fn cl, sql ->
  case MyXQL.Client.com_query(cl, sql) do
    {:ok, {:err_packet, code, msg}} -> raise "#{code} #{msg} for #{sql}"
    {:ok, other} -> other
    {:error, e} -> raise "#{inspect(e)} for #{sql}"
  end
end
with_tenant = fn name, fun ->
  {:ok, cl} = login(tenant_opts(name))
  try do fun.(cl) after logout(cl) end
end

provision_one = fn ->
  name = new_name()
  tc.(:create_database, fn -> MyXQL.query!(root, "CREATE DATABASE IF NOT EXISTS `#{name}` CHARACTER SET utf8mb4 COLLATE utf8mb4_uca1400_ai_ci", [], text) end)
  tc.(:create_user, fn -> MyXQL.query!(root, "CREATE OR REPLACE USER '#{name}'@'127.0.0.1' IDENTIFIED BY '#{secret(name)}' REQUIRE SSL WITH MAX_USER_CONNECTIONS 1 MAX_STATEMENT_TIME 10", [], text) end)
  tc.(:grant, fn -> MyXQL.query!(root, "GRANT SELECT, INSERT, UPDATE, DELETE, CREATE, ALTER, DROP, INDEX, REFERENCES ON `#{name}`.* TO '#{name}'@'127.0.0.1'", [], text) end)
  tc.(:ten_tables, fn ->
    with_tenant.(name, fn cl ->
      for i <- 1..tables do
        q!.(cl, "CREATE TABLE t#{i} (id BIGINT PRIMARY KEY AUTO_INCREMENT, k VARCHAR(64), body TEXT, created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP, INDEX (k))")
      end
      q!.(cl, "INSERT INTO t1 (k, body) VALUES ('a', 'first'), ('b', 'second'), ('c', 'third')")
    end)
  end)
  name
end

# Background sampler: an ordinary request against a random existing tenant while provisioning runs.
sampler = spawn_link(fn ->
  loop = fn loop ->
    names = Agent.get(known, & &1)
    if length(names) > 10 do
      name = names |> Enum.drop(1) |> Enum.random()
      try do
        {us, _} = :timer.tc(fn -> with_tenant.(name, fn cl -> q!.(cl, "SELECT COUNT(*) FROM t1") end) end)
        rec.(:request_during_provisioning, us)
      rescue
        _ -> rec.(:request_errors, 1)
      catch
        _, _ -> rec.(:request_errors, 1)
      end
    end
    Process.sleep(50)
    loop.(loop)
  end
  loop.(loop)
end)

checkpoint = fn count, seconds, added ->
  Process.unlink(sampler); Process.exit(sampler, :kill)
  m = Agent.get_and_update(metrics, &{&1, %{}})
  names = Agent.get(known, & &1)
  log.("\n### #{count} databases, #{count * tables} tables  (#{DateTime.utc_now() |> DateTime.truncate(:second)})\n")
  if added > 0, do: log.("  provisioning rate (16 workers):            #{Float.round(added / seconds, 1)} databases/s  (#{added} in #{round(seconds)} s)")
  for key <- [:create_database, :create_user, :grant, :ten_tables, :request_during_provisioning], l = m[key] do
    log.("  #{String.pad_trailing(to_string(key) <> ":", 42)} #{percentiles(l)}")
  end
  if m[:request_errors], do: log.("  request errors during provisioning:        #{length(m[:request_errors])}")
  sample = names |> Enum.drop(1) |> Enum.take_random(300)
  login_us = for n <- sample do {us, _} = :timer.tc(fn -> with_tenant.(n, fn cl -> q!.(cl, "SELECT 1") end) end); us end
  log.("  idle: connect + SELECT 1 + close:          #{percentiles(login_us)}")
  cold_us = for n <- sample do {us, _} = :timer.tc(fn -> with_tenant.(n, fn cl -> q!.(cl, "SELECT COUNT(*) FROM t7") end) end); us end
  log.("  idle: connect + query a cold table:        #{percentiles(cold_us)}")
  solo = for _ <- 1..20 do
    n = "vdbprobe" <> Integer.to_string(:rand.uniform(1_000_000_000))
    {us, _} = :timer.tc(fn -> MyXQL.query!(root, "CREATE USER '#{n}'@'127.0.0.1' IDENTIFIED BY 'x'", [], text) end)
    MyXQL.query!(root, "DROP USER '#{n}'@'127.0.0.1'", [], text)
    us
  end
  log.("  idle: CREATE USER alone:                   #{percentiles(solo)}")
  t = fn label, fun -> {us, r} = :timer.tc(fun); log.("  #{String.pad_trailing(label, 42)} #{Float.round(us / 1000, 1)} ms  #{r}") end
  first = hd(names)
  t.("tenant: information_schema.tables (all):", fn -> with_tenant.(first, fn cl -> q!.(cl, "SELECT COUNT(*) FROM information_schema.tables"); "" end) end)
  t.("tenant: SHOW DATABASES:", fn -> with_tenant.(first, fn cl -> q!.(cl, "SHOW DATABASES"); "" end) end)
  t.("tenant: describe own schema (columns):", fn -> with_tenant.(first, fn cl -> q!.(cl, "SELECT table_name, column_name, column_type FROM information_schema.columns WHERE table_schema = DATABASE()"); "" end) end)
  t.("root: size of one database:", fn -> MyXQL.query!(root, "SELECT SUM(data_length + index_length), COUNT(*) FROM information_schema.tables WHERE table_schema = '#{first}'", [], timeout: 3_600_000); "" end)
  t.("root: SELECT COUNT(*) FROM mysql.user:", fn -> MyXQL.query!(root, "SELECT COUNT(*) FROM mysql.user", [], timeout: 3_600_000).rows |> inspect() end)
  {:ok, reader} = MyXQL.start_link(base() ++ [username: "vdb_reader", password: "reader-pw", pool_size: 1])
  t.("reader: SHOW DATABASES:", fn -> "rows=#{MyXQL.query!(reader, "SHOW DATABASES", [], [query_type: :text, timeout: 3_600_000]).num_rows}" end)
  t.("reader: size of every database (stats job):", fn -> "rows=#{MyXQL.query!(reader, "SELECT table_schema, SUM(data_length + index_length), COUNT(*) FROM information_schema.tables WHERE table_schema LIKE 'vdb%' GROUP BY 1", [], timeout: 3_600_000).num_rows}" end)
  GenServer.stop(reader)
  t.("root: FLUSH PRIVILEGES:", fn -> MyXQL.query!(root, "FLUSH PRIVILEGES", [], [query_type: :text, timeout: 3_600_000]); "" end)
  pid = sh.("pgrep -x mariadbd | head -1")
  log.("  mariadbd RSS:                              #{div(String.to_integer(sh.("ps -o rss= -p #{pid}")), 1024)} MiB")
  log.("  mariadbd open file descriptors:            #{sh.("podman exec vdb-spike sh -c \"ls /proc/1/fd | wc -l\"")}")
  log.("  status: Open_tables=#{status.("Open_tables")} Open_table_definitions=#{status.("Open_table_definitions")} Opened_tables=#{status.("Opened_tables")} Memory_used=#{div(String.to_integer(status.("Memory_used")), 1_048_576)} MiB")
  du = sh.("podman exec vdb-spike du -sm /var/lib/mysql | cut -f1")
  files = sh.("podman exec vdb-spike sh -c 'find /var/lib/mysql -type f | wc -l'")
  log.("  data directory:                            #{du} MiB in #{files} files (#{if count > 0, do: Float.round(String.to_integer(du) * 1024 / (count * tables), 1), else: 0} KiB per table, all-in)")
end

checkpoints = [200, 1000, 2500, 5000, 10_000, 20_000, 30_000, 50_000] |> Enum.filter(&(&1 <= target and &1 > length(existing)))
if checkpoints == [], do: checkpoint.(length(existing), 1, 0)

Enum.reduce(checkpoints, length(existing), fn cp, have ->
  t0 = System.monotonic_time(:millisecond)
  1..(cp - have)
  |> Task.async_stream(fn _ ->
    name = provision_one.()
    Agent.update(known, &(&1 ++ [name]))
    File.write!(names_file, name <> "\n", [:append])
  end, max_concurrency: conc, timeout: 600_000, ordered: false)
  |> Stream.run()
  checkpoint.(cp, (System.monotonic_time(:millisecond) - t0) / 1000, cp - have)
  cp
end)
log.("\ndone")
