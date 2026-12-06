defmodule MarionetteDB.Adapter.MariaDB do
  @moduledoc """
  MariaDB storage: one database and one restricted account per logical
  database. Every statement built here interpolates only validated physical
  names, derived secrets and integers; tenant SQL never passes through
  `command/2`.
  """

  alias MarionetteDB.Adapter.MariaDB.Conn
  alias MarionetteDB.{Credentials, Host}

  @grants "SELECT, INSERT, UPDATE, DELETE, CREATE, ALTER, DROP, INDEX"
  @charset "utf8mb4"
  @collation "utf8mb4_uca1400_ai_ci"

  @type phase :: :connect | {:statement, non_neg_integer()} | :commit
  @type failure :: %{error: Conn.error(), phase: phase()}

  # ---- host checks -------------------------------------------------------

  @doc "Checks the server settings that the design depends on. Returns the list of problems found."
  @spec check_host(Host.t()) :: :ok | {:error, [String.t()]}
  def check_host(%Host{} = host) do
    with_service(host, :provisioner, fn conn ->
      vars = ~w(version enforce_storage_engine local_infile max_allowed_packet sql_mode
                innodb_flush_log_at_trx_commit max_tmp_total_space_usage character_set_server)

      {:ok, %{rows: rows}} =
        Conn.command(
          conn,
          "SHOW GLOBAL VARIABLES WHERE Variable_name IN (#{Enum.map_join(vars, ",", &"'#{&1}'")})"
        )

      v = Map.new(rows, fn [k, value] -> {String.downcase(k), value} end)
      mode = v |> Map.get("sql_mode", "") |> String.split(",")

      problems =
        [
          {not String.contains?(v["version"] || "", "MariaDB"), "the server is not MariaDB"},
          {(v["enforce_storage_engine"] || "") |> String.downcase() != "innodb",
           "enforce_storage_engine must be InnoDB"},
          {v["local_infile"] != "OFF", "local_infile must be OFF"},
          {to_int(v["max_allowed_packet"]) > 16 * 1_048_576, "max_allowed_packet must be 16 MiB or less"},
          {"STRICT_TRANS_TABLES" not in mode, "sql_mode must include STRICT_TRANS_TABLES"},
          {"ANSI_QUOTES" in mode or "NO_BACKSLASH_ESCAPES" in mode,
           "sql_mode must not include ANSI_QUOTES or NO_BACKSLASH_ESCAPES"},
          {v["innodb_flush_log_at_trx_commit"] != "1", "innodb_flush_log_at_trx_commit must be 1"},
          {to_int(v["max_tmp_total_space_usage"]) == 0, "max_tmp_total_space_usage must be set"},
          {v["character_set_server"] != @charset, "character_set_server must be #{@charset}"}
        ]
        |> Enum.filter(&elem(&1, 0))
        |> Enum.map(&elem(&1, 1))

      problems =
        problems ++
          Enum.flat_map(~w(global_priv db), fn table ->
            case Conn.command(conn, "SELECT 1 FROM mysql.#{table} LIMIT 1") do
              {:ok, _} -> []
              {:error, _} -> ["the provisioning account needs SELECT on mysql.#{table}"]
            end
          end) ++ check_reader(host) ++ check_canceller(host, Conn.connection_id(conn))

      if problems == [], do: :ok, else: {:error, problems}
    end)
    |> case do
      {:error, {_kind, _, _} = e} -> {:error, ["cannot query the host: #{inspect(e)}"]}
      {:error, {:network, reason}} -> {:error, ["cannot reach the host: #{inspect(reason)}"]}
      other -> other
    end
  end

  # A reader with global SELECT could read every account's password hash.
  defp check_reader(%Host{reader: nil}), do: []

  defp check_reader(host) do
    case with_service(host, :reader, &Conn.command(&1, "SELECT 1 FROM mysql.global_priv LIMIT 1")) do
      {:ok, _} -> ["the reader account must not be able to read the mysql schema"]
      {:error, {:engine, code, _}} when code in [1044, 1142] -> []
      {:error, e} -> ["cannot log in as the reader account: #{inspect(e)}"]
    end
  end

  # Deadlines depend on this account: without it runaway statements keep running.
  # It is asked to stop the (idle) statement of another account's session, which
  # only an account with CONNECTION ADMIN may do.
  defp check_canceller(host, other_connection_id) do
    case with_service(host, :canceller, &Conn.command(&1, "KILL QUERY #{other_connection_id}")) do
      {:ok, _} ->
        []

      {:error, {:engine, code, _}} when code in [1044, 1045, 4151] ->
        ["cannot log in as the canceller account (error #{code})"]

      {:error, {:engine, code, _}} ->
        ["the canceller account cannot stop statements (error #{code})"]

      {:error, e} ->
        ["cannot log in as the canceller account: #{inspect(e)}"]
    end
  end

  defp to_int(nil), do: 0
  defp to_int(s), do: String.to_integer(s)

  # ---- lifecycle ---------------------------------------------------------

  @doc """
  Creates the database, the account and its grants. Safe to repeat: the name is
  random and reserved in the registry first, and the derived secret is the same
  on every attempt.
  """
  @spec provision(Host.t(), String.t(), String.t(), pos_integer(), boolean()) :: :ok | {:error, Conn.error()}
  def provision(%Host{} = host, name, secret, statement_seconds, locked? \\ false)
      when is_integer(statement_seconds) and is_boolean(locked?) do
    check_identity!(name, secret)

    with_service(host, :provisioner, fn conn ->
      run_all(conn, [
        "CREATE DATABASE IF NOT EXISTS `#{name}` CHARACTER SET #{@charset} COLLATE #{@collation}",
        "ALTER DATABASE `#{name}` CHARACTER SET #{@charset} COLLATE #{@collation}",
        "CREATE OR REPLACE USER #{account(host, name)} IDENTIFIED BY '#{secret}' REQUIRE SSL " <>
          "WITH MAX_USER_CONNECTIONS 1 MAX_STATEMENT_TIME #{statement_seconds}" <>
          if(locked?, do: " ACCOUNT LOCK", else: ""),
        "GRANT #{@grants} ON `#{name}`.* TO #{account(host, name)}"
      ])
    end)
  end

  @doc "Confirms the tenant account can log in and holds exactly the intended grants."
  @spec verify(Host.t(), String.t(), String.t()) :: :ok | {:error, Conn.error() | {:grants, [String.t()]}}
  def verify(%Host{} = host, name, secret) do
    check_identity!(name, secret)

    with {:ok, conn} <- Conn.connect(host, name, secret, name) do
      try do
        with {:ok, %{rows: rows}} <- Conn.command(conn, "SHOW GRANTS") do
          grants = Enum.map(rows, fn [g] -> g end)
          expected = "GRANT SELECT, INSERT, UPDATE, DELETE, CREATE, DROP, INDEX, ALTER ON `#{name}`.* TO"

          ok? =
            length(grants) == 2 and Enum.any?(grants, &String.starts_with?(&1, "GRANT USAGE ON *.* TO")) and
              Enum.any?(grants, &String.starts_with?(&1, expected)) and
              not Enum.any?(grants, &String.contains?(&1, "GRANT OPTION"))

          if ok?, do: :ok, else: {:error, {:grants, Enum.map(grants, &redact/1)}}
        end
      after
        Conn.close(conn)
      end
    end
  end

  defp redact(grant),
    do: String.replace(grant, ~r/IDENTIFIED BY PASSWORD '[^']*'/, "IDENTIFIED BY PASSWORD '<redacted>'")

  @doc """
  Replaces the account's password and nothing else: its lock, limits and grants
  stay as they are. Sessions already open are ended, so the old password stops
  being of use at once.
  """
  @spec set_password(Host.t(), String.t(), String.t()) :: :ok | {:error, Conn.error()}
  def set_password(%Host{} = host, name, secret) do
    check_identity!(name, secret)

    with_service(host, :provisioner, fn conn ->
      with :ok <- run_all(conn, ["ALTER USER #{account(host, name)} IDENTIFIED BY '#{secret}'"]) do
        _ = Conn.command(conn, "KILL USER '#{name}'")
        :ok
      end
    end)
  end

  @doc "Refuses new logins and ends every open session of the account. Takes effect for all gateway nodes."
  @spec lock(Host.t(), String.t()) :: :ok | {:error, Conn.error()}
  def lock(%Host{} = host, name) do
    check_name!(name)

    with_service(
      host,
      :provisioner,
      &run_all(&1, ["ALTER USER #{account(host, name)} ACCOUNT LOCK", "KILL USER '#{name}'"])
    )
  end

  @spec unlock(Host.t(), String.t()) :: :ok | {:error, Conn.error()}
  def unlock(%Host{} = host, name) do
    check_name!(name)
    with_service(host, :provisioner, &run_all(&1, ["ALTER USER #{account(host, name)} ACCOUNT UNLOCK"]))
  end

  @spec drop(Host.t(), String.t()) :: :ok | {:error, Conn.error()}
  def drop(%Host{} = host, name) do
    check_name!(name)

    with_service(host, :provisioner, fn conn ->
      # A locked account's sessions are already gone; kill again in case of a retry after unlock.
      _ = Conn.command(conn, "KILL USER '#{name}'")
      run_all(conn, ["DROP DATABASE IF EXISTS `#{name}`", "DROP USER IF EXISTS #{account(host, name)}"])
    end)
  end

  @doc "Whether the database and the account still exist on the host."
  @spec exists(Host.t(), String.t()) ::
          {:ok, %{database: boolean(), account: boolean()}} | {:error, Conn.error()}
  def exists(%Host{} = host, name) do
    check_name!(name)

    with_service(host, :provisioner, fn conn ->
      with {:ok, %{rows: dbs}} <- Conn.command(conn, "SHOW DATABASES LIKE '#{name}'"),
           {:ok, %{rows: users}} <-
             Conn.command(conn, "SELECT 1 FROM mysql.global_priv WHERE User = '#{name}'") do
        {:ok, %{database: dbs != [], account: users != []}}
      end
    end)
  end

  @privilege_columns ~w(Select_priv Insert_priv Update_priv Delete_priv Create_priv Drop_priv Grant_priv
                        References_priv Index_priv Alter_priv Create_tmp_table_priv Lock_tables_priv
                        Create_view_priv Show_view_priv Create_routine_priv Alter_routine_priv Execute_priv
                        Event_priv Trigger_priv Delete_history_priv Show_create_routine_priv)
  @expected_privileges "YYYYYYNNYYNNNNNNNNNNN"

  @doc """
  Everything on the host that looks like a MarionetteDB object, for the reconciler:

    * `:databases` - `%{name => %{conforming: boolean}}` (character set and collation as pinned)
    * `:accounts` - `%{name => %{locked: boolean, conforming: boolean}}` (grants and account options as provisioned)
    * `:prepared_xa` - identifiers of prepared XA transactions, ready to pass to `rollback_xa/2`
  """
  @spec inventory(Host.t()) :: {:ok, map()} | {:error, Conn.error()}
  def inventory(%Host{} = host) do
    with_service(host, :provisioner, fn conn ->
      with {:ok, %{rows: schemata}} <-
             Conn.command(
               conn,
               "SELECT schema_name, default_character_set_name, default_collation_name " <>
                 "FROM information_schema.schemata WHERE schema_name LIKE 'vdb%'"
             ),
           {:ok, %{rows: users}} <-
             Conn.command(
               conn,
               "SELECT User, Host, JSON_VALUE(Priv, '$.account_locked'), JSON_VALUE(Priv, '$.access'), " <>
                 "JSON_VALUE(Priv, '$.max_user_connections'), JSON_VALUE(Priv, '$.ssl_type') " <>
                 "FROM mysql.global_priv WHERE User LIKE 'vdb%'"
             ),
           {:ok, %{rows: grants}} <-
             Conn.command(
               conn,
               "SELECT User, Host, Db, CONCAT(#{Enum.join(@privilege_columns, ", ")}) FROM mysql.db WHERE User LIKE 'vdb%'"
             ),
           {:ok, %{rows: xa}} <- Conn.command(conn, "XA RECOVER FORMAT='SQL'") do
        databases =
          for [name, charset, collation] <- schemata, Credentials.valid_physical_name?(name), into: %{} do
            {name, %{conforming: charset == @charset and collation == @collation}}
          end

        grants_by_user = Enum.group_by(grants, &hd/1)

        accounts =
          users
          |> Enum.filter(fn [name | _] -> Credentials.valid_physical_name?(name) end)
          |> Enum.group_by(&hd/1)
          |> Map.new(fn {name, rows} ->
            conforming =
              case {rows, Map.get(grants_by_user, name, [])} do
                {[[_, account_host, _, access, connections, ssl]], [[_, grant_host, db, privileges]]} ->
                  account_host == host.account_host and grant_host == host.account_host and db == name and
                    privileges == @expected_privileges and to_string(access) == "0" and
                    to_string(connections) == "1" and to_string(ssl) == "1"

                _ ->
                  false
              end

            {name,
             %{
               locked: Enum.any?(rows, fn [_, _, locked | _] -> locked in ["true", "1", 1, true] end),
               conforming: conforming
             }}
          end)

        {:ok, %{databases: databases, accounts: accounts, prepared_xa: Enum.map(xa, &List.last/1)}}
      end
    end)
  end

  @doc "Rolls back a prepared XA transaction found by `inventory/1`."
  @spec rollback_xa(Host.t(), String.t()) :: :ok | {:error, Conn.error()}
  def rollback_xa(%Host{} = host, xid) when is_binary(xid) do
    # The identifier comes from the server's own FORMAT='SQL' output. Accept only that shape.
    xid =~
      ~r/\A(?:'[A-Za-z0-9_.:-]*'|X'[0-9A-Fa-f]*')(?:,(?:'[A-Za-z0-9_.:-]*'|X'[0-9A-Fa-f]*'))?(?:,[0-9]+)?\z/ or
      raise ArgumentError, "unexpected XA identifier"

    with_service(host, :provisioner, &run_all(&1, ["XA ROLLBACK #{xid}"]))
  end

  @doc "Approximate table count and size of each named database."
  @spec stats(Host.t(), [String.t()]) ::
          {:ok,
           %{
             String.t() => %{
               table_count: non_neg_integer(),
               size_bytes: non_neg_integer(),
               allocated_bytes: non_neg_integer()
             }
           }}
          | {:error, Conn.error()}
  def stats(%Host{} = host, names) when is_list(names) do
    Enum.each(names, &check_name!/1)

    # One scoped query per database. A single query over the whole host takes minutes at scale.
    with_service(host, reader_or_provisioner(host), fn conn ->
      Enum.reduce_while(names, {:ok, %{}}, fn name, {:ok, acc} ->
        # Two sizes. In use: allocated pages less the free ones; deleting rows lowers it
        # within seconds. Allocated: roughly the files on disk, which only shrink on
        # TRUNCATE, DROP or a table rebuild. Both come from statistics that can lag by
        # tens of seconds after a bulk change.
        sql =
          "SELECT COUNT(*), COALESCE(SUM(GREATEST(CAST(data_length + index_length AS SIGNED) - " <>
            "CAST(data_free AS SIGNED), 0)), 0), COALESCE(SUM(data_length + index_length + data_free), 0) " <>
            "FROM information_schema.tables WHERE table_schema = '#{name}'"

        case Conn.command(conn, sql) do
          {:ok, %{rows: [[count, bytes, allocated]]}} ->
            stats = %{table_count: count, size_bytes: integer(bytes), allocated_bytes: integer(allocated)}
            {:cont, {:ok, Map.put(acc, name, stats)}}

          {:error, e} ->
            {:halt, {:error, e}}
        end
      end)
    end)
  end

  defp reader_or_provisioner(%Host{reader: nil}), do: :provisioner
  defp reader_or_provisioner(_), do: :reader

  defp integer(%Decimal{} = d), do: d |> Decimal.round(0) |> Decimal.to_integer()
  defp integer(n) when is_integer(n), do: n
  defp integer(n) when is_float(n), do: trunc(n)

  @doc "Stops a running statement (`:query`) or ends the whole session (`:connection`)."
  @spec cancel(Host.t(), non_neg_integer(), :query | :connection) :: :ok | {:error, Conn.error()}
  def cancel(%Host{} = host, connection_id, what)
      when is_integer(connection_id) and what in [:query, :connection] do
    kind = if what == :query, do: "QUERY", else: "CONNECTION"

    with_service(host, :canceller, fn conn ->
      case Conn.command(conn, "KILL #{kind} #{connection_id}") do
        {:ok, _} -> :ok
        # 1094: no such thread. It already finished, which is the outcome we wanted.
        {:error, {:engine, 1094, _}} -> :ok
        {:error, e} -> {:error, e}
      end
    end)
  end

  # ---- execution ---------------------------------------------------------

  @doc """
  Opens one connection as the tenant, runs the statements, closes it.

  `mode` is `:single` (one statement, autocommit), `:batch` (several statements,
  each autocommitted; trusted internal use) or `:transaction` (all statements in
  one transaction). `on_connected` receives the server connection id as soon as
  login succeeds, before any statement is sent, so the caller can cancel.

  On failure the `:phase` says how far execution got, which is what decides
  whether the outcome is known.
  """
  @spec execute(
          Host.t(),
          String.t(),
          String.t(),
          :single | :batch | :transaction,
          [{String.t(), [term()]}],
          map(),
          (non_neg_integer() -> any())
        ) ::
          {:ok, [MarionetteDB.Result.t()]} | {:error, failure()}
  def execute(%Host{} = host, name, secret, mode, statements, limits, on_connected) do
    check_identity!(name, secret)

    case Conn.connect(host, name, secret, name) do
      {:ok, conn} ->
        on_connected.(Conn.connection_id(conn))

        try do
          case mode do
            :transaction -> transaction(conn, statements, limits)
            _ -> each(conn, statements, limits, 0, [])
          end
        after
          Conn.close(conn)
        end

      {:error, error} ->
        {:error, %{error: error, phase: :connect}}
    end
  end

  defp each(_conn, [], _limits, _index, acc), do: {:ok, Enum.reverse(acc)}

  defp each(conn, [{sql, params} | rest], limits, index, acc) do
    case Conn.run(conn, sql, params, limits) do
      {:ok, result} -> each(conn, rest, limits, index + 1, [result | acc])
      {:error, error} -> {:error, %{error: error, phase: {:statement, index}}}
    end
  end

  defp transaction(conn, statements, limits) do
    with {:begin, {:ok, _}} <- {:begin, Conn.command(conn, "START TRANSACTION")},
         {:ok, results} <- each(conn, statements, limits, 0, []) do
      case Conn.command(conn, "COMMIT") do
        {:ok, _} -> {:ok, results}
        {:error, error} -> {:error, %{error: error, phase: :commit}}
      end
    else
      {:begin, {:error, error}} ->
        {:error, %{error: error, phase: :connect}}

      {:error, %{error: :undecodable} = failure} ->
        # The connection cannot be used again. Closing it rolls the transaction back.
        {:error, failure}

      {:error, failure} ->
        # Closing the connection would roll back anyway; this just does it promptly.
        _ = Conn.command(conn, "ROLLBACK")
        {:error, failure}
    end
  end

  @doc """
  Runs statements as a service account (`:reader` for admin reads), with an
  optional default database. Same results and failure shape as `execute/7`.
  """
  @spec service_execute(
          Host.t(),
          :reader | :provisioner,
          String.t() | nil,
          [{String.t(), [term()]}],
          map(),
          (non_neg_integer() ->
             any())
        ) ::
          {:ok, [MarionetteDB.Result.t()]} | {:error, failure()}
  def service_execute(%Host{} = host, which, database, statements, limits, on_connected) do
    database == nil or check_name!(database)
    creds = Map.fetch!(host, which)

    case Conn.connect(host, Keyword.fetch!(creds, :username), Keyword.fetch!(creds, :password), database) do
      {:ok, conn} ->
        on_connected.(Conn.connection_id(conn))

        try do
          each(conn, statements, limits, 0, [])
        after
          Conn.close(conn)
        end

      {:error, error} ->
        {:error, %{error: error, phase: :connect}}
    end
  end

  @doc """
  Writes a logical dump of one database through `write`, a function taking
  iodata and returning `:ok` or `{:error, reason}`. The dump names no database,
  so it can be loaded into any empty one. It reads one snapshot and
  fails if a table's definition changes while it runs.
  """
  @spec export(Host.t(), String.t(), (iodata() -> :ok | {:error, term()}), (non_neg_integer() -> any())) ::
          {:ok, %{tables: non_neg_integer(), rows: non_neg_integer()}} | {:error, failure()}
  def export(%Host{} = host, name, write, on_connected) do
    check_name!(name)
    creds = Map.fetch!(host, :reader)

    case Conn.connect(host, Keyword.fetch!(creds, :username), Keyword.fetch!(creds, :password), name) do
      {:ok, conn} ->
        on_connected.(Conn.connection_id(conn))

        try do
          MarionetteDB.Adapter.MariaDB.Dump.run(conn, name, write)
        after
          Conn.close(conn)
        end

      {:error, error} ->
        {:error, %{error: error, phase: :connect}}
    end
  end

  # ---- helpers -----------------------------------------------------------

  defp with_service(host, which, fun) do
    creds = Map.fetch!(host, which)

    with {:ok, conn} <-
           Conn.connect(host, Keyword.fetch!(creds, :username), Keyword.fetch!(creds, :password), nil) do
      try do
        fun.(conn)
      after
        Conn.close(conn)
      end
    end
  end

  defp run_all(conn, statements) do
    Enum.reduce_while(statements, :ok, fn sql, :ok ->
      case Conn.command(conn, sql) do
        {:ok, _} -> {:cont, :ok}
        {:error, error} -> {:halt, {:error, error}}
      end
    end)
  end

  defp account(host, name), do: "'#{name}'@'#{host.account_host}'"

  defp check_name!(name) do
    Credentials.valid_physical_name?(name) or raise ArgumentError, "invalid physical name"
  end

  defp check_identity!(name, secret) do
    check_name!(name)
    (is_binary(secret) and secret =~ ~r/\A[A-Za-z0-9_-]{32,}\z/) or raise ArgumentError, "invalid secret"
  end
end
