import Spike
text = [query_type: :text]
long = [timeout: 300_000]
root = open(root_opts())
ms = fn fun -> t0 = System.monotonic_time(:millisecond); r = fun.(); {r, System.monotonic_time(:millisecond) - t0} end
timed = fn label, fun -> {r, t} = ms.(fun); IO.puts("     (#{label}: #{t} ms)"); r end
status = fn name -> MyXQL.query!(root, "SHOW GLOBAL STATUS LIKE '#{name}'", [], text).rows |> hd() |> Enum.at(1) |> String.to_integer() end

section("1. Retests on fresh connections")
a = provision(root, new_name(), limits: "MAX_USER_CONNECTIONS 1 MAX_STATEMENT_TIME 3")
c = open(tenant_opts(a))
probe(c, "CREATE TABLE t (id INT PRIMARY KEY)")
try do MyXQL.query_many(c, "INSERT INTO t VALUES (3); INSERT INTO t VALUES (4)", [], query_type: :text) catch _, _ -> :crashed end
close(c)
c = open(tenant_opts(a))
probe(c, "SELECT COUNT(*) FROM t", [], label: "rows after text-protocol 'INSERT 3; INSERT 4' (2 means both statements ran)")
vars = ~w(max_statement_time max_session_mem_used max_tmp_session_space_usage max_recursive_iterations)
probe(c, "SELECT #{Enum.map_join(vars, ", ", &"@@session.#{&1}")}", [], label: "limits before")
probe(c, "SET SESSION max_statement_time=0, max_session_mem_used=1099511627776, max_tmp_session_space_usage=0, max_recursive_iterations=4294967295", [], [query_type: :binary, label: "prepared: SET SESSION <all four limits>"])
probe(c, "SELECT #{Enum.map_join(vars, ", ", &"@@session.#{&1}")}", [], label: "limits after ")
probe(c, "SET STATEMENT max_statement_time=0 FOR SELECT 1", [], [query_type: :binary, label: "prepared: SET STATEMENT max_statement_time=0 FOR SELECT 1"])
close(c)
c = open(tenant_opts(a))
probe(c, "XA START 'x1'", [], text)
probe(c, "INSERT INTO t VALUES (100)", [], text)
probe(c, "XA END 'x1'", [], text)
probe(c, "XA PREPARE 'x1'", [], text)
close(c)
Process.sleep(500)
r = probe(root, "XA RECOVER", [], [query_type: :text, label: "root, after tenant disconnected: XA RECOVER"])
probe(root, "SELECT trx_state, trx_started FROM information_schema.innodb_trx")
if match?({:ok, %{rows: [_ | _]}}, r), do: probe(root, "XA ROLLBACK 'x1'", [], text)

note("does MAX_STATEMENT_TIME 3 stop writes and DDL?")
c = open(tenant_opts(a))
probe(c, "CREATE TABLE big (id INT PRIMARY KEY, v VARCHAR(200))")
timed.("INSERT..SELECT 10M rows", fn -> probe(c, "INSERT INTO big SELECT seq, REPEAT('x', 200) FROM seq_1_to_10000000", [], long) end)
probe(c, "SELECT COUNT(*) FROM big", [], long)
close(c)
MyXQL.query!(root, "ALTER USER '#{a}'@'127.0.0.1' WITH MAX_STATEMENT_TIME 300", [], text)
c = open(tenant_opts(a))
timed.("load 3M rows (limit 300 s)", fn -> probe(c, "INSERT IGNORE INTO big SELECT seq, REPEAT('x', 200) FROM seq_1_to_3000000", [], long) end)
close(c)
MyXQL.query!(root, "ALTER USER '#{a}'@'127.0.0.1' WITH MAX_STATEMENT_TIME 1", [], text)
c = open(tenant_opts(a))
timed.("UPDATE all rows, limit 1 s", fn -> probe(c, "UPDATE big SET v = REPEAT('y', 200)", [], long) end)
timed.("ALTER TABLE ADD INDEX, limit 1 s", fn -> probe(c, "ALTER TABLE big ADD INDEX (v)", [], long) end)
timed.("ALTER TABLE FORCE (rebuild), limit 1 s", fn -> probe(c, "ALTER TABLE big FORCE", [], long) end)
timed.("DELETE all rows, limit 1 s", fn -> probe(c, "DELETE FROM big", [], long) end)
probe(c, "SELECT COUNT(*) FROM big", [], long)
close(c)

section("2. Temporary space and memory limits with real spills (MAX_STATEMENT_TIME 120)")
MyXQL.query!(root, "ALTER USER '#{a}'@'127.0.0.1' WITH MAX_STATEMENT_TIME 120", [], text)
c = open(tenant_opts(a))
spill = fn n -> "SELECT COUNT(*) FROM (SELECT DISTINCT CONCAT(seq, REPEAT('x', 500)) r FROM seq_1_to_#{n}) t" end
t0 = status.("Created_tmp_disk_tables")
timed.("DISTINCT over 1.5 GB, session tmp limit 256 MB", fn -> probe(c, spill.(3_000_000), [], long) end)
IO.puts("     Created_tmp_disk_tables +#{status.("Created_tmp_disk_tables") - t0}, Max_tmp_space_used=#{status.("Max_tmp_space_used")}")
probe(c, "SET SESSION max_tmp_session_space_usage = 0", [], text)
timed.("DISTINCT over 3 GB after tenant removed session limit; global tmp limit 2 GB", fn -> probe(c, spill.(6_000_000), [], long) end)
IO.puts("     Max_tmp_space_used=#{status.("Max_tmp_space_used")}")
close(c)
c = open(tenant_opts(a))
probe(c, "SET SESSION tmp_memory_table_size = 8589934592, max_heap_table_size = 8589934592", [], text)
timed.("600 MB in-memory temp table, session memory limit 64 MB", fn -> probe(c, "SELECT COUNT(*) FROM (SELECT DISTINCT CONCAT(seq, REPEAT('x', 200)) r FROM seq_1_to_3000000) t", [], long) end)
probe(c, "SET SESSION max_session_mem_used = 1099511627776", [], text)
rss = fn -> {out, _} = System.cmd("sh", ["-c", "ps -o rss= -C mariadbd | head -1"]); String.trim(out) end
before = rss.()
timed.("same after tenant raised its own memory limit", fn -> probe(c, "SELECT COUNT(*) FROM (SELECT DISTINCT CONCAT(seq, REPEAT('x', 200)) r FROM seq_1_to_3000000) t", [], long) end)
IO.puts("     mariadbd RSS before=#{before} kB after=#{rss.()} kB; Max_memory_used status: #{inspect(MyXQL.query!(root, "SHOW GLOBAL STATUS LIKE 'Memory_used%'", [], text).rows)}")
close(c)

section("3. Authentication plugins")
probe(root, "INSTALL SONAME 'auth_ed25519'", [], text)
probe(root, "CREATE OR REPLACE USER 'vdb_ed'@'127.0.0.1' IDENTIFIED VIA ed25519 USING PASSWORD('ed-pw')", [], text)
IO.puts("  MyXQL login to an ed25519 account => #{inspect(case login(base() ++ [username: "vdb_ed", password: "ed-pw"]) do {:ok, cl} -> logout(cl); :ok; e -> e end)}")
probe(root, "DROP USER 'vdb_ed'@'127.0.0.1'", [], text)
probe(root, "SELECT plugin FROM mysql.user WHERE user = '#{a}'", [], label: "plugin used by tenant accounts created with IDENTIFIED BY")

section("4. Bounding results")
MyXQL.query!(root, "ALTER USER '#{a}'@'127.0.0.1' WITH MAX_STATEMENT_TIME 300", [], text)
c = open(tenant_opts(a))
probe(c, "DROP TABLE big")
probe(c, "CREATE TABLE wide (id INT PRIMARY KEY, v VARCHAR(200))")
timed.("load 1M rows x 200 bytes", fn -> probe(c, "INSERT INTO wide SELECT seq, REPEAT('x', 200) FROM seq_1_to_1000000", [], long) end)
peak = fn fun ->
  :erlang.garbage_collect()
  base_mem = :erlang.memory(:total)
  parent = self()
  sampler = spawn(fn ->
    loop = fn loop, mx ->
      receive do
        :stop -> send(parent, {:peak, mx})
      after 2 -> loop.(loop, max(mx, :erlang.memory(:total)))
      end
    end
    loop.(loop, base_mem)
  end)
  {r, t} = ms.(fun)
  send(sampler, :stop)
  mx = receive do {:peak, m} -> m end
  {r, t, div(mx - base_mem, 1_048_576)}
end
tmp0 = status.("Created_tmp_disk_tables")
{r, t, mb} = peak.(fn -> MyXQL.query!(c, "SELECT * FROM wide", [], long).num_rows end)
IO.puts("  plain query, whole result buffered:            rows=#{r} #{t} ms, BEAM peak +#{mb} MiB")
{r, t, mb} = peak.(fn ->
  {:ok, rows} = MyXQL.transaction(c, fn conn -> MyXQL.stream(conn, "SELECT * FROM wide", [], max_rows: 500) |> Stream.flat_map(& &1.rows) |> Enum.take(1001) end, long)
  length(rows)
end)
IO.puts("  server cursor, stop after 1001 rows:           rows=#{r} #{t} ms, BEAM peak +#{mb} MiB, Created_tmp_disk_tables +#{status.("Created_tmp_disk_tables") - tmp0}, Max_tmp_space_used=#{status.("Max_tmp_space_used")}")
{r, t, mb} = peak.(fn ->
  {:ok, rows} = MyXQL.transaction(c, fn conn -> MyXQL.stream(conn, "SELECT * FROM wide WHERE id < 0", [], max_rows: 500) |> Stream.flat_map(& &1.rows) |> Enum.take(1001) end, long)
  length(rows)
end)
IO.puts("  server cursor on an empty result:              rows=#{r} #{t} ms, BEAM peak +#{mb} MiB")
{r, t, mb} = peak.(fn -> MyXQL.query!(c, "SELECT * FROM (SELECT * FROM wide) AS vdb_bounded LIMIT 1001", [], long).num_rows end)
IO.puts("  wrapped in outer LIMIT 1001:                   rows=#{r} #{t} ms, BEAM peak +#{mb} MiB")
{r, t, mb} = peak.(fn -> MyXQL.query!(c, "SELECT * FROM (SELECT * FROM wide ORDER BY v, id DESC) AS vdb_bounded LIMIT 1001", [], long).num_rows end)
IO.puts("  wrapped, inner ORDER BY on unindexed column:   rows=#{r} #{t} ms, BEAM peak +#{mb} MiB")
probe(c, "SELECT * FROM (SELECT a.id, b.id FROM wide a JOIN wide b ON a.id = b.id LIMIT 3) AS vdb_bounded LIMIT 1001", [], label: "wrap breaks on duplicate column names:")
probe(c, "SET STATEMENT sql_select_limit = 5 FOR SELECT id FROM wide", [], [query_type: :text, label: "SET STATEMENT sql_select_limit=5 FOR SELECT id FROM wide"])
probe(c, "SET STATEMENT sql_select_limit = 5 FOR SELECT id FROM wide LIMIT 20", [], [query_type: :text, label: "SET STATEMENT sql_select_limit=5 FOR SELECT ... LIMIT 20 (explicit LIMIT wins?)"])
note("low-level client: prepare, execute with read-only cursor, fetch 1001, close socket")
{:ok, cl0} = (close(c); Process.sleep(100); login(tenant_opts(a)))
{r, t, mb} = peak.(fn ->
  {:ok, {:com_stmt_prepare_ok, sid, _, _, _}} = MyXQL.Client.com_stmt_prepare(cl0, "SELECT * FROM wide")
  {:ok, res} = MyXQL.Client.com_stmt_execute(cl0, sid, [], :cursor_type_read_only)
  cols = elem(res, 1)
  {:ok, fetched} = MyXQL.Client.com_stmt_fetch(cl0, sid, cols, 1001)
  elem(fetched, 2)
end)
IO.puts("  MyXQL.Client cursor fetch:                     rows=#{r} #{t} ms, BEAM peak +#{mb} MiB, connection_id known at connect=#{cl0.connection_id}")
logout(cl0)

for n <- [a] do
  MyXQL.query!(root, "DROP DATABASE IF EXISTS `#{n}`", [], text)
  MyXQL.query!(root, "DROP USER IF EXISTS '#{n}'@'127.0.0.1'", [], text)
end
IO.puts("\ndone (connect cost is measured by 04_connect_cost.exs)")
