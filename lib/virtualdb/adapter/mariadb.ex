defmodule VirtualDB.Adapter.MariaDB do
  @moduledoc """
  MariaDB storage: one database and one restricted account per logical
  database. Every statement built here interpolates only validated physical
  names, derived secrets and integers; tenant SQL never passes through
  `command/2`.
  """

  alias VirtualDB.Adapter.MariaDB.Conn
  alias VirtualDB.{Credentials, Host}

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
          {to_int(v["max_tmp_total_space_usage"]) == 0, "max_tmp_total_space_usage must be set"}
        ]
        |> Enum.filter(&elem(&1, 0))
        |> Enum.map(&elem(&1, 1))

      if problems == [], do: :ok, else: {:error, problems}
    end)
    |> case do
      {:error, {_kind, _, _} = e} -> {:error, ["cannot query the host: #{inspect(e)}"]}
      {:error, {:network, reason}} -> {:error, ["cannot reach the host: #{inspect(reason)}"]}
      other -> other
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
  @spec provision(Host.t(), String.t(), String.t(), pos_integer()) :: :ok | {:error, Conn.error()}
  def provision(%Host{} = host, name, secret, statement_seconds) when is_integer(statement_seconds) do
    check_identity!(name, secret)

    with_service(host, :provisioner, fn conn ->
      run_all(conn, [
        "CREATE DATABASE IF NOT EXISTS `#{name}` CHARACTER SET #{@charset} COLLATE #{@collation}",
        "ALTER DATABASE `#{name}` CHARACTER SET #{@charset} COLLATE #{@collation}",
        "CREATE OR REPLACE USER #{account(host, name)} IDENTIFIED BY '#{secret}' REQUIRE SSL " <>
          "WITH MAX_USER_CONNECTIONS 1 MAX_STATEMENT_TIME #{statement_seconds}",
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
          {:ok, [VirtualDB.Result.t()]} | {:error, failure()}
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

      {:error, failure} ->
        # Closing the connection would roll back anyway; this just does it promptly.
        _ = Conn.command(conn, "ROLLBACK")
        {:error, failure}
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
