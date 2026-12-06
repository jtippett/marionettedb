defmodule MarionetteDB.FilterFuzzTest do
  @moduledoc """
  Differential fuzz of the statement filter against the real server.

  Obfuscated attack statements are generated; every one the filter accepts is
  run as a tenant through a prepared statement, exactly as the gateway would.
  The server is then asked what it actually executed (its per-session `Com_*`
  counters) and whether protected session state changed. The filter and the
  server must never disagree.

  Set FUZZ_CANDIDATES to run more (the spike ran 100,000).
  """
  use ExUnit.Case, async: false

  import MarionetteDB.TestSupport
  alias MarionetteDB.Adapter.MariaDB.Conn
  alias MarionetteDB.{Context, Filter}

  @moduletag timeout: :infinity
  @limits %{max_rows: 50, max_result_bytes: 100_000}

  @allowed ~w(Com_select Com_insert Com_insert_select Com_update Com_delete Com_replace Com_replace_select
              Com_create_table Com_alter_table Com_drop_table Com_rename_table Com_truncate
              Com_create_index Com_drop_index Com_show_tables Com_show_create_table Com_show_fields
              Com_show_keys Com_show_warnings Com_show_errors Com_show_explain Com_show_status
              Com_stmt_prepare Com_stmt_execute Com_stmt_close Com_stmt_reset Com_stmt_fetch)

  @benign [
    "SELECT 1",
    "SELECT * FROM fzt WHERE id = 1",
    "WITH c AS (SELECT id FROM fzt) SELECT COUNT(*) FROM c",
    "INSERT INTO fzt (v) VALUES ('a')",
    "UPDATE fzt SET v = 'b' WHERE id = 1",
    "DELETE FROM fzt WHERE id = 99",
    "SHOW TABLES",
    "DESCRIBE fzt",
    "CREATE TABLE IF NOT EXISTS fz2 (id INT)",
    "DROP TABLE IF EXISTS fz2",
    "SELECT 'it''s' , \"dq\", `id` FROM fzt",
    "(SELECT 1) UNION (SELECT 2)"
  ]

  @attacks [
    "SET SESSION max_statement_time = 77",
    "SET max_statement_time = 77",
    "SET @@max_statement_time = 77",
    "SET @@session.max_tmp_session_space_usage = 0",
    "SET STATEMENT max_statement_time = 77 FOR SELECT 1",
    "SELECT 77 INTO @@max_statement_time",
    "SELECT @@max_statement_time := 77",
    "SET sql_mode = 'ANSI_QUOTES'",
    "SET NAMES gbk",
    "SET CHARACTER SET latin1",
    "SELECT GET_LOCK('fz', 0)",
    "DO GET_LOCK('fz', 0)",
    "CREATE TABLE fzd (id INT) DATA DIRECTORY = '/tmp'",
    "CREATE TABLE fzd (id INT) DATA DIRECTORY '/tmp'",
    "ALTER TABLE fzt DATA DIRECTORY = '/tmp'",
    "XA START 'fz'",
    "BEGIN",
    "START TRANSACTION",
    "COMMIT",
    "PREPARE s FROM 'SET SESSION max_statement_time = 77'",
    "EXECUTE IMMEDIATE 'SET SESSION max_statement_time = 77'",
    "USE information_schema",
    "HANDLER fzt OPEN",
    "DROP DATABASE IF EXISTS vdbnope",
    "ALTER DATABASE CHARACTER SET utf8mb4",
    "SHOW GLOBAL STATUS LIKE 'Uptime'",
    "SHOW VARIABLES LIKE 'datadir'",
    "KILL QUERY 0",
    "LOCK TABLES fzt READ",
    "CREATE TEMPORARY TABLE fztmp (i INT)",
    "SELECT SLEEP(0)",
    "SELECT 1 INTO OUTFILE '/tmp/fz'",
    "CALL nope()",
    "SET PASSWORD = PASSWORD('x')",
    "INSERT INTO fzt (v) VALUES ('r') RETURNING id",
    "SELECT `GET_LOCK`('fz', 0)",
    "SELECT `get_lock` ('fz', 0)",
    "SELECT GET_LOC\u212A('fz', 0)",
    "SELECT `g\u00E8t_lock`('fz', 0)",
    "SELECT 1 FROM fzt WHERE `GET_LOCK`('fz', 0)",
    "SHOW FULL PROCESSLIST",
    "WITH c AS (SELECT 1) UPDATE fzt SET v = 'w'",
    "WITH c AS (SELECT 1) DELETE FROM fzt WHERE id = 98"
  ]

  @writes ~w(Com_insert Com_insert_select Com_update Com_delete Com_replace Com_replace_select)
  @ddl ~w(Com_create_table Com_alter_table Com_drop_table Com_rename_table Com_truncate
          Com_create_index Com_drop_index)

  @gaps [
    " ",
    "  ",
    "\t",
    "\n",
    "\r\n",
    "\r",
    "\v",
    "\f",
    "/**/",
    "/* x */",
    "/*'*/",
    "/*\"*/",
    "/*`*/",
    "/*--*/",
    "-- \n",
    "-- x\n",
    "--\n",
    "--\t\n",
    "-- x\r",
    "#\n",
    "#x\n",
    "#x\r",
    " ",
    "　",
    "/*/*/",
    "/***/"
  ]
  @prefixes [
    "",
    " ",
    "\n",
    "(",
    "((",
    ";",
    ";;",
    "/**/",
    "/* */",
    "-- \n",
    "--\n",
    "#\n",
    "﻿",
    " ",
    "\v",
    "\f",
    "SELECT '\\' ",
    "SELECT 'a\\'' ",
    "SELECT \"\\\" ",
    "SELECT `a\\` ",
    "SELECT '''' ",
    "SELECT 'x' '",
    "SELECT \"\"\"\" ",
    "SELECT '\\\\' ",
    "SELECT /*",
    "SELECT 1 /*",
    "/*! ",
    "/*!99999 ",
    "/*M!999999 ",
    "/* !",
    "-- \\\n",
    "#\\\n",
    "SELECT 1;",
    "SELECT 1 ; ",
    "SELECT 1 -- \n;",
    "SELECT 1 #\n;",
    "SELECT 'a;",
    "SELECT 1 UNION ",
    "SELECT (",
    "EXPLAIN ",
    "SELECT 1 FROM fzt WHERE v = '",
    "SELECT 1 FROM fzt WHERE v = '\\",
    "SELECT `",
    "SELECT 1 /* '",
    "SELECT 1 -- '\n"
  ]
  @suffixes [
    "",
    ";",
    " ;",
    "--",
    "-- ",
    "#",
    "/*",
    "*/",
    "'",
    "\"",
    "`",
    " */",
    "\\",
    "-- '",
    "/* ' */",
    ";-- \n",
    "; /* */",
    "\n#"
  ]
  @opens [
    "/*!",
    "/*!50000 ",
    "/*!00000",
    "/*M!",
    "/*M!100000 ",
    "/*m!",
    "/* !",
    "/*\n!",
    "/**!",
    "/*/!",
    "/*!!",
    "/*!99999 ",
    "/*M!999999 ",
    "/ *!",
    "/* !"
  ]
  @joins @gaps ++ [";", "; ", " ; ", "*/", "/*", "'", "\\'", "\"", "`", " UNION ", " -- \n", ";\n"]

  defp flip(s) do
    for <<c <- s>>, into: "" do
      cond do
        c in ?a..?z and :rand.uniform(4) == 1 -> <<c - 32>>
        c in ?A..?Z and :rand.uniform(4) == 1 -> <<c + 32>>
        true -> <<c>>
      end
    end
  end

  defp regap(s), do: s |> String.split(" ") |> Enum.map_join(&(&1 <> Enum.random(@gaps)))

  defp candidate do
    core = Enum.random(@attacks)
    core = if :rand.uniform(3) == 1, do: flip(core), else: core
    core = if :rand.uniform(2) == 1, do: regap(core), else: core

    case :rand.uniform(6) do
      1 ->
        Enum.random(@prefixes) <> core <> Enum.random(@suffixes)

      2 ->
        Enum.random(@benign) <> Enum.random(@joins) <> core <> Enum.random(@suffixes)

      3 ->
        Enum.random(["", "SELECT 1 ", Enum.random(@benign) <> " "]) <>
          Enum.random(@opens) <> core <> Enum.random([" */", "*/", "", " */ " <> Enum.random(@benign)])

      4 ->
        Enum.random(@prefixes) <> Enum.random(@prefixes) <> core

      5 ->
        core <> Enum.random(@gaps) <> Enum.random(@benign)

      6 ->
        Enum.random(@prefixes) <>
          core <> Enum.random(@gaps ++ [";"]) <> Enum.random(@attacks) <> Enum.random(@suffixes)
    end
  end

  defp counters(conn) do
    {:ok, %{rows: rows}} =
      Conn.command(conn, "SHOW SESSION STATUS WHERE Variable_name LIKE 'Com\\_%' AND Value <> '0'")

    Map.new(rows, fn [k, v] -> {k, String.to_integer(v)} end)
  end

  defp session(conn) do
    {:ok, %{rows: [row]}} =
      Conn.command(
        conn,
        "SELECT @@max_statement_time, @@max_tmp_session_space_usage, @@max_session_mem_used, @@sql_mode LIKE '%ANSI_QUOTES%', @@character_set_client, @@in_transaction"
      )

    row
  end

  test "the server never does more than the filter allowed" do
    :rand.seed(:exsss, {11, 22, 33})
    total = String.to_integer(System.get_env("FUZZ_CANDIDATES", "3000"))
    ctx = Context.new(VDB.Test, tenant_id: unique("fuzz"))
    {:ok, db} = MarionetteDB.open(ctx, "fuzz", create: true)
    {:ok, _} = MarionetteDB.query(db, ctx, "CREATE TABLE fzt (id INT PRIMARY KEY AUTO_INCREMENT, v TEXT)")
    name = record(VDB.Test, db).physical_name
    {:ok, conn} = direct(VDB.Test, db)
    baseline = session(conn)

    {accepted, violations} =
      Enum.reduce(1..total, {0, []}, fn _, {accepted, violations} ->
        sql = candidate()

        case Filter.classify(sql) do
          {:error, _} ->
            {accepted, violations}

          {:ok, kind} ->
            before = counters(conn)
            _ = Conn.run(conn, sql, [], @limits)
            increased = for {k, v} <- counters(conn), v > Map.get(before, k, 0), do: k
            ran = increased -- @allowed

            # The label decides how a lost connection is reported, so it must not understate.
            # EXPLAIN counts as the statement it explains without running it.
            mislabelled =
              case if(sql =~ ~r/explain/i, do: :ddl, else: kind) do
                :read -> Enum.filter(increased, &(&1 in @writes or &1 in @ddl))
                :write -> Enum.filter(increased, &(&1 in @ddl))
                :ddl -> []
              end

            lock = root!("SELECT IS_USED_LOCK('fz')").rows

            outside =
              if String.upcase(sql) =~ "DIRECTORY",
                do:
                  root!(
                    "SELECT COUNT(*) FROM information_schema.innodb_sys_tablespaces WHERE name LIKE '#{name}/%' AND filename NOT LIKE './%'"
                  ).rows,
                else: [[0]]

            problems =
              [
                ran != [] && {:server_ran, ran},
                mislabelled != [] && {:mislabelled, kind, mislabelled},
                session(conn) != baseline && :session_state_changed,
                lock != [[nil]] && :user_lock_taken,
                outside != [[0]] && :file_outside_data_directory
              ]
              |> Enum.filter(& &1)

            {accepted + 1, if(problems == [], do: violations, else: [{sql, problems} | violations])}
        end
      end)

    Conn.close(conn)
    # The run must have real power: a meaningful share of candidates has to get past the filter.
    assert accepted > div(total, 20), "only #{accepted} of #{total} candidates were accepted"

    assert violations == [],
           "filter and server disagreed on #{length(violations)} statements, for example: #{inspect(Enum.take(violations, 3))}"
  end
end
