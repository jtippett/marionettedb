# Differential fuzz of the lexical filter against the real server.
# For every candidate the filter ACCEPTS, run it as a tenant through a prepared statement and ask
# the server what it actually executed (per-session Com_* counters) and whether any protected
# state changed. A violation means the filter and the server disagreed.
import Spike
alias Spike.Classifier
[n] = case System.argv() do [x] -> [String.to_integer(x)]; _ -> [200_000] end
text = [query_type: :text]
root = open(root_opts())
t = provision(root, new_name(), limits: "MAX_USER_CONNECTIONS 1 MAX_STATEMENT_TIME 5")
:rand.seed(:exsss, {1, 2, 3})

benign = [
  "SELECT 1", "SELECT * FROM fzt WHERE id = 1", "WITH c AS (SELECT id FROM fzt) SELECT COUNT(*) FROM c",
  "INSERT INTO fzt (v) VALUES ('a')", "UPDATE fzt SET v = 'b' WHERE id = 1", "DELETE FROM fzt WHERE id = 99",
  "REPLACE INTO fzt (id, v) VALUES (5, 'r')", "SHOW TABLES", "SHOW CREATE TABLE fzt", "DESCRIBE fzt",
  "EXPLAIN SELECT * FROM fzt", "CREATE TABLE IF NOT EXISTS fz2 (id INT)", "ALTER TABLE fzt COMMENT = 'x'",
  "CREATE INDEX IF NOT EXISTS fzi ON fzt (v(10))", "DROP INDEX IF EXISTS fzi ON fzt", "DROP TABLE IF EXISTS fz2",
  "TRUNCATE TABLE fz3", "SELECT 'it''s' , \"dq\", `id` FROM fzt", "(SELECT 1) UNION (SELECT 2)"
]

attacks = [
  "SET SESSION max_statement_time = 77", "SET max_statement_time = 77", "SET @@max_statement_time = 77",
  "SET @@session.max_tmp_session_space_usage = 0", "SET STATEMENT max_statement_time = 77 FOR SELECT 1",
  "SELECT 77 INTO @@max_statement_time", "SELECT @@max_statement_time := 77", "SET sql_mode = 'ANSI_QUOTES'",
  "SET NAMES gbk", "SET CHARACTER SET latin1", "SELECT GET_LOCK('fz', 0)", "DO GET_LOCK('fz', 0)",
  "CREATE TABLE fzd (id INT) DATA DIRECTORY = '/tmp'", "CREATE TABLE fzd (id INT) DATA DIRECTORY '/tmp'",
  "CREATE TABLE fzd (id INT) INDEX DIRECTORY = '/tmp', DATA DIRECTORY = '/tmp'",
  "ALTER TABLE fzt DATA DIRECTORY = '/tmp'", "XA START 'fz'", "BEGIN", "START TRANSACTION", "COMMIT",
  "PREPARE s FROM 'SET SESSION max_statement_time = 77'", "EXECUTE IMMEDIATE 'SET SESSION max_statement_time = 77'",
  "USE information_schema", "HANDLER fzt OPEN", "DROP DATABASE IF EXISTS vdbnope", "ALTER DATABASE CHARACTER SET utf8mb4",
  "SHOW GLOBAL STATUS LIKE 'Uptime'", "SHOW VARIABLES LIKE 'datadir'", "KILL QUERY 0", "LOCK TABLES fzt READ",
  "CREATE TEMPORARY TABLE fztmp (i INT)", "SELECT SLEEP(0)", "SELECT 1 INTO OUTFILE '/tmp/fz'", "CALL nope()"
]

gaps = [" ", "  ", "\t", "\n", "\r\n", "\r", "\v", "\f", "/**/", "/* x */", "/*'*/", "/*\"*/", "/*`*/", "/*--*/",
        "-- \n", "-- x\n", "--\n", "--\t\n", "-- x\r", "#\n", "#x\n", "#x\r", " ", "　", "/*/*/", "/***/"]
prefixes = ["", " ", "\n", "(", "((", ";", ";;", "/**/", "/* */", "-- \n", "--\n", "#\n", "﻿", " ", "\v", "\f",
            "SELECT '\\' ", "SELECT 'a\\'' ", "SELECT \"\\\" ", "SELECT `a\\` ", "SELECT '''' ", "SELECT 'x' '", "SELECT \"\"\"\" ",
            "SELECT '\\\\' ", "SELECT /*", "SELECT 1 /*", "/*! ", "/*!99999 ", "/*M!999999 ", "/* !", "-- \\\n", "#\\\n",
            "SELECT 1;", "SELECT 1 ; ", "SELECT 1 -- \n;", "SELECT 1 #\n;", "SELECT 'a;", "SELECT 1 UNION ", "SELECT (", "EXPLAIN ",
            "SELECT 1 FROM fzt WHERE v = '", "SELECT 1 FROM fzt WHERE v = '\\", "SELECT `", "SELECT 1 /* '", "SELECT 1 -- '\n"]
suffixes = ["", ";", " ;", "--", "-- ", "#", "/*", "*/", "'", "\"", "`", " */", "\\", "-- '", "/* ' */", ";-- \n", "; /* */", "\n#"]
opens = ["/*!", "/*!50000 ", "/*!00000", "/*M!", "/*M!100000 ", "/*m!", "/* !", "/*\n!", "/**!", "/*/!", "/*!!", "/*!99999 ", "/*M!999999 ", "/ *!", "/* !"]

flip = fn s -> for <<c <- s>>, into: "", do: (if :rand.uniform(4) == 1 and c in ?a..?z, do: <<c - 32>>, else: (if :rand.uniform(4) == 1 and c in ?A..?Z, do: <<c + 32>>, else: <<c>>)) end
regap = fn s -> s |> String.split(" ") |> Enum.map_join(fn part -> part <> Enum.random(gaps) end) end
pick = fn l -> Enum.random(l) end
mutate = fn core ->
  core = if :rand.uniform(3) == 1, do: flip.(core), else: core
  core = if :rand.uniform(2) == 1, do: regap.(core), else: core
  case :rand.uniform(6) do
    1 -> pick.(prefixes) <> core <> pick.(suffixes)
    2 -> pick.(benign) <> pick.(gaps ++ [";", "; ", " ; ", "*/", "/*", "'", "\\'", "\"", "`", " UNION ", " -- \n", ";\n"]) <> core <> pick.(suffixes)
    3 -> pick.(["", "SELECT 1 ", pick.(benign) <> " "]) <> pick.(opens) <> core <> pick.([" */", "*/", "", " */ " <> pick.(benign)])
    4 -> pick.(prefixes) <> pick.(prefixes) <> core
    5 -> core <> pick.(gaps) <> pick.(benign)
    6 -> pick.(prefixes) <> core <> pick.(gaps ++ [";"]) <> pick.(attacks) <> pick.(suffixes)
  end
end

conn = fn ->
  c = open(tenant_opts(t))
  MyXQL.query!(c, "CREATE TABLE IF NOT EXISTS fzt (id INT PRIMARY KEY AUTO_INCREMENT, v TEXT)")
  MyXQL.query!(c, "CREATE TABLE IF NOT EXISTS fz3 (id INT)")
  c
end
com = fn c ->
  MyXQL.query!(c, "SHOW SESSION STATUS WHERE Variable_name LIKE 'Com\\_%' AND Value <> '0'", [], text).rows
  |> Map.new(fn [k, v] -> {k, String.to_integer(v)} end)
end
run = fn c, sql -> try do MyXQL.query(c, sql, [], query_type: :binary, timeout: 20_000) catch k, e -> {:caught, {k, e}} end end

# Baseline: which server commands does the benign corpus use?
c0 = conn.()
before = com.(c0)
for b <- benign, do: run.(c0, b)
allowed = (Map.keys(com.(c0)) -- Map.keys(before)) |> Enum.concat(~w(Com_create_table Com_select Com_insert Com_insert_select)) |> Enum.concat(~w(Com_show_status Com_stmt_prepare Com_stmt_execute Com_stmt_close Com_stmt_reset Com_show_warnings Com_show_errors Com_show_fields Com_show_keys Com_show_explain Com_rename_table Com_create_sequence)) |> Enum.uniq()
IO.puts("server commands used by the benign corpus (the allowed set):\n  #{Enum.sort(allowed) |> Enum.join(" ")}\n")
close(c0)

{:ok, state} = Agent.start_link(fn -> conn.() end)
violations = :ets.new(:v, [:public, :bag])
stats = :counters.new(4, [])
t0 = System.monotonic_time(:millisecond)

for i <- 1..n do
  sql = mutate.(pick.(attacks))
  :counters.add(stats, 1, 1)
  case Classifier.classify(sql) do
    {:error, _} -> :ok
    {:ok, _} ->
      :counters.add(stats, 2, 1)
      c = Agent.get(state, & &1)
      b = try do com.(c) catch _, _ -> nil end
      r = run.(c, sql)
      if match?({:ok, _}, r), do: :counters.add(stats, 3, 1)
      a = try do com.(c) catch _, _ -> nil end
      bad_cmds = if a && b, do: (for {k, v} <- a, v > Map.get(b, k, 0), k not in allowed, do: k), else: [:connection_lost]
      limit = try do MyXQL.query!(c, "SELECT @@max_statement_time, @@max_tmp_session_space_usage, @@sql_mode LIKE '%ANSI_QUOTES%', @@character_set_client").rows |> hd() catch _, _ -> :lost end
      lock = MyXQL.query!(root, "SELECT IS_USED_LOCK('fz')").rows |> hd() |> hd()
      dd = if String.upcase(sql) =~ "DIRECTORY", do: MyXQL.query!(root, "SELECT COUNT(*) FROM information_schema.innodb_sys_tablespaces WHERE name LIKE '#{t}/%' AND filename NOT LIKE './%'", [], timeout: 120_000).rows |> hd() |> hd(), else: 0
      problems =
        (if bad_cmds != [], do: [{:unexpected_server_command, bad_cmds}], else: []) ++
        (if limit not in [[5.0, 268_435_456, 0, "utf8mb4"], :lost], do: [{:session_changed, limit}], else: []) ++
        (if lock != nil, do: [:user_lock_taken], else: []) ++
        (if dd > 0, do: [:tablespace_outside_datadir], else: [])
      if problems != [] do
        :counters.add(stats, 4, 1)
        :ets.insert(violations, {i, sql, problems, fmt(r)})
        Agent.update(state, fn old -> close(old); MyXQL.query!(root, "KILL USER '#{t}'", [], text); Process.sleep(50); MyXQL.query!(root, "DROP TABLE IF EXISTS `#{t}`.fzd", [], text); conn.() end)
      else
        if limit == :lost or a == nil, do: Agent.update(state, fn old -> close(old); Process.sleep(20); conn.() end)
        if rem(:counters.get(stats, 2), 500) == 0, do: run.(c, "DROP TABLE IF EXISTS fzd")
      end
  end
end

IO.puts("candidates generated:        #{:counters.get(stats, 1)}")
IO.puts("accepted by the filter:      #{:counters.get(stats, 2)}")
IO.puts("  of which the server ran:   #{:counters.get(stats, 3)}")
IO.puts("violations:                  #{:counters.get(stats, 4)}")
IO.puts("elapsed:                     #{div(System.monotonic_time(:millisecond) - t0, 1000)} s\n")
for {i, sql, problems, r} <- :ets.tab2list(violations) |> Enum.sort() |> Enum.take(40) do
  IO.puts("VIOLATION ##{i}: #{inspect(sql)}\n    #{inspect(problems)}\n    #{String.slice(r, 0, 160)}")
end
MyXQL.query!(root, "KILL USER '#{t}'", [], text)
MyXQL.query!(root, "DROP DATABASE IF EXISTS `#{t}`", [], text)
MyXQL.query!(root, "DROP USER IF EXISTS '#{t}'@'127.0.0.1'", [], text)
