defmodule MarionetteDB.Adapter.MariaDB do
  @moduledoc """
  MariaDB storage: one database and two restricted accounts per logical
  database, one read-write and one read-only. Every statement built here
  interpolates only validated physical names, derived secrets and integers;
  tenant SQL never passes through `command/2`.

  A read-only transaction is not a wall: inside `START TRANSACTION READ ONLY`
  the server refuses INSERT, UPDATE and DELETE (1792) but still runs CREATE,
  ALTER, TRUNCATE and DROP. An account granted only `SELECT` is refused all of
  them (1142), so reads use such an account.
  """

  alias MarionetteDB.Adapter.MariaDB.{Conn, CopySwap, Hold}
  alias MarionetteDB.{Credentials, Host, Migrations, RetryKey}

  @grants "SELECT, INSERT, UPDATE, DELETE, CREATE, ALTER, DROP, INDEX"
  @read_grants "SELECT"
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
                innodb_flush_log_at_trx_commit max_tmp_total_space_usage character_set_server
                innodb_force_primary_key)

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
          {v["character_set_server"] != @charset, "character_set_server must be #{@charset}"},
          {host.require_primary_keys and v["innodb_force_primary_key"] != "ON",
           "innodb_force_primary_key must be ON, because this host is configured with require_primary_keys: true"}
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
  Creates the database, its two accounts and their grants. Safe to repeat: the
  name is reserved in the registry first, and the derived secrets are the same
  on every attempt.

  `options` gives `:statement_seconds`, `:write_connections` and
  `:read_connections`. With `locked?` both accounts are created locked.
  """
  @spec provision(Host.t(), String.t(), %{write: String.t(), read: String.t()}, map(), boolean()) ::
          :ok | {:error, Conn.error()}
  def provision(%Host{} = host, name, %{write: write, read: read}, options, locked? \\ false)
      when is_boolean(locked?) do
    check_identity!(host, name, write)
    check_identity!(host, name, read)
    lock = if locked?, do: " ACCOUNT LOCK", else: ""

    with_service(host, :provisioner, fn conn ->
      run_all(conn, [
        "CREATE DATABASE IF NOT EXISTS `#{name}` CHARACTER SET #{@charset} COLLATE #{@collation}",
        "ALTER DATABASE `#{name}` CHARACTER SET #{@charset} COLLATE #{@collation}",
        "CREATE OR REPLACE USER #{account(host, name, :write)} IDENTIFIED BY '#{write}' REQUIRE SSL " <>
          account_limits(options, :write) <> lock,
        "GRANT #{@grants} ON `#{name}`.* TO #{account(host, name, :write)}",
        "CREATE OR REPLACE USER #{account(host, name, :read)} IDENTIFIED BY '#{read}' REQUIRE SSL " <>
          account_limits(options, :read) <> lock,
        "GRANT #{@read_grants} ON `#{name}`.* TO #{account(host, name, :read)}"
      ])
    end)
  end

  defp account_limits(%{statement_seconds: seconds} = options, access)
       when is_integer(seconds) and seconds > 0 do
    connections = connections(options, access)
    "WITH MAX_USER_CONNECTIONS #{connections} MAX_STATEMENT_TIME #{seconds}"
  end

  # Zero would mean "no limit" to the server, so it is never sent.
  defp connections(options, :write), do: positive!(Map.fetch!(options, :write_connections))
  defp connections(options, :read), do: positive!(Map.fetch!(options, :read_connections))

  defp positive!(n) when is_integer(n) and n > 0, do: n

  @doc """
  Sets how many connections each of a database's accounts may hold. Sessions
  already open are not affected.
  """
  @spec set_connections(Host.t(), String.t(), map()) :: :ok | {:error, Conn.error()}
  def set_connections(%Host{} = host, name, options) do
    check_name!(host, name)

    with_service(host, :provisioner, fn conn ->
      run_all(conn, [
        "ALTER USER #{account(host, name, :write)} WITH MAX_USER_CONNECTIONS #{connections(options, :write)}",
        "ALTER USER IF EXISTS #{account(host, name, :read)} " <>
          "WITH MAX_USER_CONNECTIONS #{connections(options, :read)}"
      ])
    end)
  end

  @doc "Confirms both tenant accounts can log in and hold exactly the intended grants."
  @spec verify(Host.t(), String.t(), %{write: String.t(), read: String.t()}) ::
          :ok | {:error, Conn.error() | {:grants, [String.t()]}}
  def verify(%Host{} = host, name, %{write: write, read: read}) do
    with :ok <-
           verify(
             host,
             name,
             :write,
             write,
             "GRANT SELECT, INSERT, UPDATE, DELETE, CREATE, DROP, INDEX, ALTER ON `#{name}`.* TO"
           ),
         do: verify(host, name, :read, read, "GRANT SELECT ON `#{name}`.* TO")
  end

  defp verify(host, name, access, secret, expected) do
    check_identity!(host, name, secret)

    with {:ok, conn} <- Conn.connect(host, Credentials.account_name(name, access), secret, name) do
      try do
        with {:ok, %{rows: rows}} <- Conn.command(conn, "SHOW GRANTS") do
          grants = Enum.map(rows, fn [g] -> g end)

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
  Replaces both accounts' passwords and nothing else: their locks, limits and
  grants stay as they are. Sessions already open are ended, so the old
  passwords stop being of use at once.
  """
  @spec set_password(Host.t(), String.t(), %{write: String.t(), read: String.t()}) ::
          :ok | {:error, Conn.error()}
  def set_password(%Host{} = host, name, %{write: write, read: read}) do
    check_identity!(host, name, write)
    check_identity!(host, name, read)

    with_service(host, :provisioner, fn conn ->
      with :ok <-
             run_all(conn, [
               "ALTER USER #{account(host, name, :write)} IDENTIFIED BY '#{write}'",
               # A database made before read-only accounts existed has none yet.
               # The next read, or the reconciler, creates it.
               "ALTER USER IF EXISTS #{account(host, name, :read)} IDENTIFIED BY '#{read}'"
             ]) do
        kill(conn, name)
        :ok
      end
    end)
  end

  @doc """
  Refuses new logins to both accounts and ends every open session, and any
  migration under way. Takes effect for all gateway nodes. A kept copy stays.
  """
  @spec lock(Host.t(), String.t()) :: :ok | {:error, :held | Conn.error()}
  def lock(%Host{} = host, name) do
    check_name!(host, name)

    with_service(host, :provisioner, fn conn ->
      with {:ok, _} <- CopySwap.stop(host, conn, name, :all),
           do:
             run_all(conn, [
               "ALTER USER #{account(host, name, :write)} ACCOUNT LOCK",
               "ALTER USER IF EXISTS #{account(host, name, :read)} ACCOUNT LOCK",
               "KILL USER '#{name}'",
               "KILL USER '#{Credentials.account_name(name, :read)}'"
             ])
    end)
  end

  @spec unlock(Host.t(), String.t()) :: :ok | {:error, Conn.error()}
  def unlock(%Host{} = host, name) do
    check_name!(host, name)

    with_service(
      host,
      :provisioner,
      &run_all(&1, [
        "ALTER USER #{account(host, name, :write)} ACCOUNT UNLOCK",
        "ALTER USER IF EXISTS #{account(host, name, :read)} ACCOUNT UNLOCK"
      ])
    )
  end

  @spec drop(Host.t(), String.t()) :: :ok | {:error, :held | Conn.error()}
  def drop(%Host{} = host, name) do
    check_name!(host, name)

    with_service(host, :provisioner, fn conn ->
      # A copy left by an interrupted migration holds the same data, and the kept
      # copy older data; stopping clears both.
      with {:ok, _} <- CopySwap.stop(host, conn, name, 0) do
        # A locked account's sessions are already gone; kill again in case of a retry after unlock.
        kill(conn, name)

        run_all(conn, [
          "DROP DATABASE IF EXISTS `#{name}`",
          "DROP USER IF EXISTS #{account(host, name, :write)}",
          "DROP USER IF EXISTS #{account(host, name, :read)}"
        ])
      end
    end)
  end

  defp kill(conn, name) do
    _ = Conn.command(conn, "KILL USER '#{name}'")
    _ = Conn.command(conn, "KILL USER '#{Credentials.account_name(name, :read)}'")
  end

  @doc "Whether the database and each of its accounts still exist on the host."
  @spec exists(Host.t(), String.t()) ::
          {:ok, %{database: boolean(), account: boolean(), read_account: boolean()}} | {:error, Conn.error()}
  def exists(%Host{} = host, name) do
    check_name!(host, name)
    reader = Credentials.account_name(name, :read)

    with_service(host, :provisioner, fn conn ->
      with {:ok, %{rows: dbs}} <- Conn.command(conn, "SHOW DATABASES LIKE '#{name}'"),
           {:ok, %{rows: users}} <-
             Conn.command(conn, "SELECT User FROM mysql.global_priv WHERE User IN ('#{name}', '#{reader}')") do
        users = List.flatten(users)
        {:ok, %{database: dbs != [], account: name in users, read_account: reader in users}}
      end
    end)
  end

  @privilege_columns ~w(Select_priv Insert_priv Update_priv Delete_priv Create_priv Drop_priv Grant_priv
                        References_priv Index_priv Alter_priv Create_tmp_table_priv Lock_tables_priv
                        Create_view_priv Show_view_priv Create_routine_priv Alter_routine_priv Execute_priv
                        Event_priv Trigger_priv Delete_history_priv Show_create_routine_priv)
  @expected_privileges %{write: "YYYYYYNNYYNNNNNNNNNNN", read: "YNNNNNNNNNNNNNNNNNNNN"}

  @doc """
  Everything on the host that looks like an object of this instance (its name
  prefix), for the reconciler:

    * `:databases` - `%{name => %{conforming: boolean}}` (character set and collation as pinned)
    * `:accounts`, `:read_accounts` - the read-write and read-only accounts, keyed by database name:
      `%{name => %{locked: boolean, conforming: boolean, connections: integer}}`. `conforming`
      covers grants, TLS and global privileges; `connections` is the account's connection
      limit, which the reconciler compares with the record.
    * `:migration_copies` - ids of databases with a copy made by a migration, running,
      interrupted or kept, to pass to `sweep_migration/3`
    * `:prepared_xa` - identifiers of prepared XA transactions, ready to pass to `rollback_xa/2`
  """
  @spec inventory(Host.t()) :: {:ok, map()} | {:error, Conn.error()}
  def inventory(%Host{} = host) do
    # The prefix is a validated lowercase letter and digits, so it holds no LIKE wildcard.
    like = "LIKE '#{host.name_prefix}%'"

    with_service(host, :provisioner, fn conn ->
      with {:ok, %{rows: schemata}} <-
             Conn.command(
               conn,
               "SELECT schema_name, default_character_set_name, default_collation_name " <>
                 "FROM information_schema.schemata WHERE schema_name #{like}"
             ),
           {:ok, %{rows: users}} <-
             Conn.command(
               conn,
               "SELECT User, Host, JSON_VALUE(Priv, '$.account_locked'), JSON_VALUE(Priv, '$.access'), " <>
                 "JSON_VALUE(Priv, '$.max_user_connections'), JSON_VALUE(Priv, '$.ssl_type') " <>
                 "FROM mysql.global_priv WHERE User #{like}"
             ),
           {:ok, %{rows: grants}} <-
             Conn.command(
               conn,
               "SELECT User, Host, Db, CONCAT(#{Enum.join(@privilege_columns, ", ")}) FROM mysql.db WHERE User #{like}"
             ),
           {:ok, %{rows: xa}} <- Conn.command(conn, "XA RECOVER FORMAT='SQL'") do
        databases =
          for [name, charset, collation] <- schemata, valid_name?(host, name), into: %{} do
            {name, %{conforming: charset == @charset and collation == @collation}}
          end

        grants_by_user = Enum.group_by(grants, &hd/1)

        accounts =
          users
          |> Enum.flat_map(fn [user | _] = row ->
            case owner(host, user) do
              nil -> []
              owner -> [{owner, row}]
            end
          end)
          |> Enum.group_by(fn {owner, _} -> owner end, fn {_, row} -> row end)
          |> Enum.map(fn {{name, access}, rows} ->
            {access, name, account_state(host, name, access, rows, Map.get(grants_by_user, hd(hd(rows)), []))}
          end)

        {:ok,
         %{
           databases: databases,
           accounts: for({:write, name, state} <- accounts, into: %{}, do: {name, state}),
           read_accounts: for({:read, name, state} <- accounts, into: %{}, do: {name, state}),
           migration_copies:
             (schemata ++ users)
             |> Enum.map(fn [name | _] -> CopySwap.scratch_id(host, name) end)
             |> Enum.reject(&is_nil/1)
             |> Enum.uniq(),
           prepared_xa: Enum.map(xa, &List.last/1)
         }}
      end
    end)
  end

  # The database an account belongs to, and which of its two accounts it is.
  defp owner(host, user) do
    base = String.replace_suffix(user, "_ro", "")

    cond do
      not valid_name?(host, base) -> nil
      user == base -> {base, :write}
      user == Credentials.account_name(base, :read) -> {base, :read}
      true -> nil
    end
  end

  defp account_state(host, name, access, rows, grants) do
    {conforming, connections} =
      case {rows, grants} do
        {[[_, account_host, _, access_bits, connections, ssl]], [[_, grant_host, db, privileges]]} ->
          {account_host == host.account_host and grant_host == host.account_host and db == name and
             privileges == @expected_privileges[access] and to_string(access_bits) == "0" and
             to_string(ssl) == "1", to_integer(connections)}

        _ ->
          {false, nil}
      end

    %{
      locked: Enum.any?(rows, fn [_, _, locked | _] -> locked in ["true", "1", 1, true] end),
      conforming: conforming,
      connections: connections
    }
  end

  defp to_integer(n) when is_integer(n), do: n
  defp to_integer(s) when is_binary(s), do: String.to_integer(s)
  defp to_integer(_), do: nil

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
    Enum.each(names, &check_name!(host, &1))

    # One scoped query per database. A single query over the whole host takes minutes at scale.
    with_service(host, reader_or_provisioner(host), fn conn ->
      Enum.reduce_while(names, {:ok, %{}}, fn name, {:ok, acc} ->
        # Two sizes. In use: allocated pages less the free ones; deleting rows lowers it
        # within seconds. Allocated: roughly the files on disk, which only shrink on
        # TRUNCATE, DROP or a table rebuild. Both come from statistics that can lag by
        # tens of seconds after a bulk change.
        # The library's own tables count towards size, not towards the table limit.
        sql =
          "SELECT COUNT(CASE WHEN table_name NOT IN (#{Migrations.reserved_sql()}) THEN 1 END), " <>
            "COALESCE(SUM(GREATEST(CAST(data_length + index_length AS SIGNED) - " <>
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

  `access` picks the account: `:write` (read-write) or `:read` (read-only).
  `mode` is `:single` (one statement, autocommit), `:batch` (several statements,
  each autocommitted; trusted internal use), `:transaction` (all statements in
  one transaction), `{:keyed, request}` (a transaction under a retry key) or
  `{:keyed_ddl, request}` (one schema statement under a retry key, best
  effort) or `{:keyed_lookup, request}` (only look the key up, answering
  `{:ok, :not_recorded}` if it is not there). `request` holds the key, a fingerprint of the request, the
  retention in seconds and a function that seals the results for storage.
  `on_connected` receives the server connection id as soon as login succeeds,
  before any statement is sent, so the caller can cancel.

  A keyed call whose key was already used returns `{:replay, hash, stored}`,
  the fingerprint and sealed result the first call stored.

  On failure the `:phase` says how far execution got, which is what decides
  whether the outcome is known. `%{phase: :connect, error: :held}` means a
  migration is holding writers off.
  """
  @spec execute(
          Host.t(),
          String.t(),
          :read | :write,
          String.t(),
          :single | :batch | :transaction | {:keyed | :keyed_ddl | :keyed_lookup, map()},
          [{String.t(), [term()]}],
          map(),
          (non_neg_integer() -> any())
        ) ::
          {:ok, [MarionetteDB.Result.t()]} | {:replay, binary(), binary() | nil} | {:error, failure()}
  def execute(%Host{} = host, name, access, secret, mode, statements, limits, on_connected)
      when access in [:read, :write] do
    check_identity!(host, name, secret)

    case Conn.connect(host, Credentials.account_name(name, access), secret, name) do
      {:ok, conn} ->
        on_connected.(Conn.connection_id(conn))

        try do
          with :ok <- enter(conn, name, access) do
            case mode do
              :transaction -> transaction(conn, statements, limits, nil)
              {:keyed, request} -> transaction(conn, statements, limits, request)
              {:keyed_ddl, request} -> keyed_ddl(conn, statements, limits, request)
              {:keyed_lookup, request} -> keyed_lookup(conn, request, limits)
              _ -> each(conn, statements, limits, 0, [])
            end
          end
        after
          Conn.close(conn)
        end

      {:error, error} ->
        {:error, %{error: error, phase: :connect}}
    end
  end

  # Every session that could write takes part in the write hold, whatever it is
  # about to run. The read-only account cannot write and is never held.
  defp enter(_conn, _name, :read), do: :ok

  defp enter(conn, name, :write) do
    case Hold.enter(conn, name) do
      :ok -> :ok
      # The session was ended. Nothing of the tenant's was sent.
      {:error, {:engine, 1927, _}} -> {:error, %{error: {:network, :killed}, phase: :connect}}
      # The server answered with an error, such as being stopped at the deadline.
      {:error, {:engine, _, _} = error} -> {:error, %{error: error, phase: {:statement, 0}}}
      # Held, or the connection is gone. Nothing of the tenant's was sent.
      {:error, error} -> {:error, %{error: error, phase: :connect}}
    end
  end

  defp each(_conn, [], _limits, _index, acc), do: {:ok, Enum.reverse(acc)}

  defp each(conn, [{sql, params} | rest], limits, index, acc) do
    case Conn.run(conn, sql, params, limits) do
      {:ok, result} -> each(conn, rest, limits, index + 1, [result | acc])
      {:error, error} -> {:error, %{error: error, phase: {:statement, index}}}
    end
  end

  # With a retry key the key is inserted first, so a second call with the same
  # key waits on the first one's row lock and then fails with 1062 if it
  # committed. The result is stored just before COMMIT.
  defp transaction(conn, statements, limits, request) do
    prune(conn, request, limits)

    with {:begin, {:ok, _}} <- {:begin, Conn.command(conn, "START TRANSACTION")},
         :ok <- claim(conn, request, limits, true),
         {:ok, results} <- each(conn, statements, limits, 0, []),
         :ok <- store(conn, request, results, limits) do
      case Conn.command(conn, "COMMIT") do
        {:ok, _} -> {:ok, results}
        {:error, error} -> {:error, %{error: error, phase: :commit}}
      end
    else
      {:begin, {:error, error}} ->
        {:error, %{error: error, phase: :connect}}

      :taken ->
        _ = Conn.command(conn, "ROLLBACK")
        replay(conn, request, limits)

      {:error, %{error: :undecodable} = failure} ->
        # The connection cannot be used again. Closing it rolls the transaction back.
        {:error, failure}

      {:error, failure} ->
        # Closing the connection would roll back anyway; this just does it promptly.
        _ = Conn.command(conn, "ROLLBACK")
        {:error, failure}
    end
  end

  # A schema statement commits by itself and cannot share a transaction with
  # the key. The key is looked up first and recorded just after the statement:
  # if the connection is lost in between, a retry runs the statement again.
  defp keyed_ddl(conn, statements, limits, request) do
    case lookup(conn, request, limits) do
      :none ->
        with {:ok, results} <- each(conn, statements, limits, 0, []) do
          _ = remember(conn, request, results, limits, true)
          {:ok, results}
        end

      found ->
        found
    end
  end

  # Only looks the key up, for a request the gateway would otherwise refuse
  # (a database over its quota): a recorded key is answered, nothing runs.
  defp keyed_lookup(conn, request, limits) do
    case lookup(conn, request, limits) do
      :none -> {:ok, :not_recorded}
      {:error, failure} -> {:error, %{failure | phase: :lookup}}
      found -> found
    end
  end

  @key_table "`#{RetryKey.table()}`"

  @create_key_table "CREATE TABLE IF NOT EXISTS #{@key_table} (" <>
                      "retry_key VARBINARY(128) NOT NULL PRIMARY KEY, " <>
                      "request_hash BINARY(32) NOT NULL, " <>
                      "result MEDIUMBLOB, " <>
                      "created_at DATETIME(6) NOT NULL, " <>
                      "KEY created_at (created_at)) ENGINE=InnoDB"

  # Old keys go a hundred at a time, on the next keyed write to the same
  # database. A failure here changes nothing and is left for the next one.
  defp prune(_conn, nil, _limits), do: :ok

  defp prune(conn, request, limits) do
    _ =
      Conn.run(
        conn,
        "DELETE FROM #{@key_table} WHERE created_at < UTC_TIMESTAMP(6) - INTERVAL ? SECOND LIMIT 100",
        [request.retention_seconds],
        limits
      )

    :ok
  end

  defp claim(_conn, nil, _limits, _create?), do: :ok

  defp claim(conn, request, limits, create?) do
    sql = "INSERT INTO #{@key_table} (retry_key, request_hash, created_at) VALUES (?, ?, UTC_TIMESTAMP(6))"

    case Conn.run(conn, sql, [request.key, request.hash], limits) do
      {:ok, _} ->
        :ok

      {:error, {:engine, 1062, _}} ->
        :taken

      {:error, {:engine, 1146, _}} when create? ->
        # First use, or the tenant dropped the table. Creating it commits the
        # transaction, which is still empty.
        with {:ok, _} <- Conn.command(conn, @create_key_table),
             {:ok, _} <- Conn.command(conn, "START TRANSACTION") do
          claim(conn, request, limits, false)
        else
          {:error, error} -> {:error, %{error: error, phase: :retry_key}}
        end

      {:error, error} ->
        {:error, %{error: error, phase: :retry_key}}
    end
  end

  defp store(_conn, nil, _results, _limits), do: :ok

  defp store(conn, request, results, limits) do
    case request.seal.(results) do
      {:ok, sealed} ->
        sql = "UPDATE #{@key_table} SET result = ? WHERE retry_key = ?"

        case Conn.run(conn, sql, [sealed, request.key], limits) do
          {:ok, _} -> :ok
          {:error, error} -> {:error, %{error: error, phase: :retry_key}}
        end

      {:error, reason} ->
        {:error, %{error: reason, phase: :retry_key}}
    end
  end

  defp remember(conn, request, results, limits, create?) do
    sql =
      "INSERT INTO #{@key_table} (retry_key, request_hash, result, created_at) " <>
        "VALUES (?, ?, ?, UTC_TIMESTAMP(6))"

    with {:ok, sealed} <- request.seal.(results) do
      case Conn.run(conn, sql, [request.key, request.hash, sealed], limits) do
        {:error, {:engine, 1146, _}} when create? ->
          with {:ok, _} <- Conn.command(conn, @create_key_table),
               do: remember(conn, request, results, limits, false)

        other ->
          other
      end
    end
  end

  defp lookup(conn, request, limits) do
    sql = "SELECT request_hash, result FROM #{@key_table} WHERE retry_key = ?"

    case Conn.run(conn, sql, [request.key], limits) do
      {:ok, %{rows: [[hash, stored]]}} -> {:replay, hash, stored}
      {:ok, %{rows: []}} -> :none
      {:error, {:engine, 1146, _}} -> :none
      {:error, error} -> {:error, %{error: error, phase: :retry_key}}
    end
  end

  defp replay(conn, request, limits) do
    case lookup(conn, request, limits) do
      {:replay, _, _} = found -> found
      # Pruned in the moment since the insert failed.
      :none -> {:error, %{error: :retry_key_vanished, phase: :replay}}
      {:error, failure} -> {:error, %{failure | phase: :replay}}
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
    database == nil or check_name!(host, database)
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
  fails if a table is created, dropped, renamed or altered, or a migration
  swaps in new tables, while it runs.
  """
  @spec export(Host.t(), String.t(), (iodata() -> :ok | {:error, term()}), (non_neg_integer() -> any())) ::
          {:ok, %{tables: non_neg_integer(), rows: non_neg_integer()}} | {:error, failure()}
  def export(%Host{} = host, name, write, on_connected) do
    check_name!(host, name)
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

  # ---- migrations --------------------------------------------------------

  @doc "Applies migration files to a copy and swaps it in. `MarionetteDB.migrate/4` describes the steps."
  def migrate(%Host{} = host, name, plan, ready, options, on_connected) do
    check_name!(host, name)
    CopySwap.run(host, name, plan, ready, options, on_connected)
  end

  @doc """
  Waits for a migration whose answer was lost to end, and returns what is
  applied. `on_connected` receives the server connection id, so the caller can end it.
  """
  def settle_migration(%Host{} = host, name, wait_ms, on_connected) do
    check_name!(host, name)
    CopySwap.settle(host, name, wait_ms, on_connected)
  end

  @doc """
  Removes what an interrupted migration left, by an id from `inventory/1`, and
  the kept copy once it is older than `keep_ms`.
  """
  def sweep_migration(%Host{} = host, id, keep_ms), do: CopySwap.sweep(host, id, keep_ms)

  @doc "The database's kept copy, or nil. See `MarionetteDB.Admin.kept_copy/2`."
  def kept_copy(%Host{} = host, name) do
    check_name!(host, name)
    CopySwap.kept(host, name)
  end

  @doc "Puts the kept copy back in place. `MarionetteDB.Admin.undo_migration/2` describes it."
  def undo_migration(%Host{} = host, name, ready, options, on_connected) do
    check_name!(host, name)
    CopySwap.restore(host, name, ready, options, on_connected)
  end

  # ---- the migration lock ------------------------------------------------

  @doc """
  Opens a session that holds the database's migration lock, without waiting for
  it: `{:error, :held}` if another session has it or a migration is running.
  The lock lasts as long as the session, which the server ends after `idle_s`
  seconds without a `keep_lock/1`.
  """
  @spec take_lock(Host.t(), String.t(), pos_integer()) ::
          {:ok, Conn.t(), non_neg_integer()} | {:error, :held | Conn.error()}
  def take_lock(%Host{} = host, name, idle_s) when is_integer(idle_s) and idle_s > 0 do
    check_name!(host, name)
    creds = host.provisioner

    with {:ok, conn} <-
           Conn.connect(host, Keyword.fetch!(creds, :username), Keyword.fetch!(creds, :password), nil) do
      with :ok <- run_all(conn, ["SET SESSION wait_timeout = #{idle_s}"]),
           :ok <- Hold.lock(conn, Hold.id(name)) do
        {:ok, conn, Conn.connection_id(conn)}
      else
        error ->
          Conn.close(conn)
          error
      end
    end
  end

  @doc "Tells the server the lock's session is still in use."
  @spec keep_lock(Conn.t()) :: :ok | {:error, Conn.error()}
  def keep_lock(conn), do: run_all(conn, ["DO 1"])

  @doc "Gives the lock up and ends its session."
  @spec release_lock(Conn.t(), String.t()) :: :ok
  def release_lock(conn, name) do
    # Closing alone would do, but the server would release the lock a moment later.
    _ = Hold.unlock(conn, Hold.id(name))
    Conn.close(conn)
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

  defp account(host, name, access), do: "'#{Credentials.account_name(name, access)}'@'#{host.account_host}'"

  defp valid_name?(host, name), do: Credentials.valid_physical_name?(name, host.name_prefix)

  defp check_name!(host, name) do
    valid_name?(host, name) or raise ArgumentError, "invalid physical name"
  end

  defp check_identity!(host, name, secret) do
    check_name!(host, name)
    (is_binary(secret) and secret =~ ~r/\A[A-Za-z0-9_-]{32,}\z/) or raise ArgumentError, "invalid secret"
  end
end
