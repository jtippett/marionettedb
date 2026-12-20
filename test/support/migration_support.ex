defmodule MarionetteDB.TestSupport.Migration do
  @moduledoc "What the migration tests share: ways to look behind the gateway while one runs."
  import MarionetteDB.TestSupport
  alias MarionetteDB.Adapter.MariaDB.Hold

  @doc "The database's kept copy on the server (the newest scratch database with a marker), or nil."
  def kept(name) do
    %{rows: rows} =
      root!(
        "SELECT table_schema FROM information_schema.tables " <>
          "WHERE table_schema LIKE 'vdb--#{Hold.id(name)}%k' AND table_name = 'marionettedb_kept'"
      )

    rows
    |> List.flatten()
    |> Enum.max_by(&one!("SELECT made_at FROM `#{&1}`.marionettedb_kept"), NaiveDateTime, fn -> nil end)
  end

  @doc """
  Databases, accounts and sessions that a migration of `name` made and has not
  removed, apart from the kept copy.
  """
  def leftovers(name), do: scratch(name) -- List.wrap(kept(name))

  @doc "Everything on the server that carries the database's scratch name."
  def scratch(name) do
    like = "LIKE 'vdb--#{Hold.id(name)}%'"

    %{rows: rows} =
      root!(
        "SELECT schema_name FROM information_schema.schemata WHERE schema_name #{like} " <>
          "UNION ALL SELECT User FROM mysql.global_priv WHERE User #{like} " <>
          "UNION ALL SELECT User FROM information_schema.processlist WHERE User #{like}"
      )

    List.flatten(rows)
  end

  @doc "The server's connection id of the session that is migrating `name`, or nil."
  def holder(name), do: one!("SELECT IS_USED_LOCK('marionettedb:#{Hold.id(name)}:migration')")

  @doc "The statement a migration file is running at the moment, with its session: `[id, account, sql]`, or nil."
  def running_file(name) do
    # The SQL is visible during preparation too. Inject faults only once
    # the server is executing the long query on the temporary account.
    %{rows: rows} =
      root!(
        "SELECT ID, USER, INFO FROM information_schema.processlist " <>
          "WHERE USER LIKE 'vdb--#{Hold.id(name)}%' AND COMMAND = 'Execute' AND STATE = 'Sending data' AND INFO LIKE '%SHA2%'"
      )

    List.first(rows)
  end

  def one!(sql), do: sql |> root!() |> Map.fetch!(:rows) |> hd() |> hd()

  def wait_for(fun, attempts \\ 500) do
    cond do
      value = fun.() -> value
      attempts == 0 -> raise "waited too long"
      true -> Process.sleep(10) && wait_for(fun, attempts - 1)
    end
  end

  @doc """
  SQL that keeps the server busy until it is stopped (far longer than any limit in
  these tests), or with `seconds`, for at least about that long. Needs `numbers/0` first.
  """
  def slow(target \\ nil) do
    limit = if target, do: " AND c.n < #{round(target * 4)}", else: ""

    "INSERT INTO slow_log SELECT COUNT(SHA2(CONCAT(a.n, b.n, c.n), 512)) FROM numbers a, numbers b, numbers c " <>
      "WHERE a.n >= 0#{limit}"
  end

  def numbers do
    "CREATE TABLE numbers (n INT PRIMARY KEY); CREATE TABLE slow_log (x BIGINT);" <>
      "INSERT INTO numbers WITH RECURSIVE r AS (SELECT 0 AS n UNION ALL SELECT n + 1 FROM r WHERE n < 999) SELECT n FROM r;"
  end
end
