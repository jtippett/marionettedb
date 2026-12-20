defmodule MarionetteDB.Adapter.MariaDB.CopySwap do
  @moduledoc false
  # Applies migration files to a copy of a tenant's database and swaps the copy
  # in with one RENAME TABLE.
  #
  # Two sessions, on purpose:
  #
  #   * The holder is the provisioning account. It takes the write hold, copies
  #     the rows, and runs the RENAME. If it dies the hold is gone, and so is
  #     the only session that could swap: a copy that has missed a write can
  #     never go live.
  #   * The files are tenant SQL, so they run as a temporary account that
  #     has the usual read-write grants on the copy and nothing else. It cannot
  #     reach the live database, let alone another tenant's.
  #
  # The tenant's own accounts, their grants and their locks are not touched:
  # the live database keeps its name, and only the tables inside it change.
  #
  # Leftovers of an interrupted run are two scratch databases and an account
  # whose names carry the database's id. They are removed by the next run that has
  # something to apply, the reconciler, or a purge.
  #
  # The old tables are kept. The swap moves them to the second scratch database,
  # and with them, in the same statement, a marker table into its place there.
  # So a scratch database is a kept copy if and only if it holds the marker: one
  # that an interrupted run left behind never does. A later swap, or a restore,
  # makes a newer kept copy, and only the newest counts; the others are leftovers.

  alias MarionetteDB.Adapter.MariaDB.{Conn, Hold}
  alias MarionetteDB.{Credentials, Host, Migrations}

  @grants "SELECT, INSERT, UPDATE, DELETE, CREATE, ALTER, DROP, INDEX"
  @metadata %{max_rows: 100_000, max_result_bytes: 64 * 1_048_576}
  # A reader may be using a table. New readers queue behind a waiting RENAME, so
  # it gives up after this long, lets them through and tries again.
  @rename_wait_s 5
  # How long a suspension or deletion waits for a migration it ended to be gone.
  @stop_ms 10_000

  @type failure :: %{error: term(), phase: :prepare | {:file, String.t(), pos_integer()} | :swap}
  # How long a kept copy stays: for good, or this many milliseconds after it was made.
  @type keep :: :all | non_neg_integer()
  @type kept :: %{database: String.t(), made_at: NaiveDateTime.t(), age_ms: integer()}

  @marker Migrations.kept_table()
  @staged Migrations.staged_kept_table()

  @doc """
  Runs the migration. `plan` takes the applied `[{name, hash}]` and returns
  `{:ok, pending_files}` or `{:error, reason}`; `ready` is asked just before the
  swap and returns `:ok` or `{:error, reason}`. `options` gives `:deadline`
  (monotonic ms), `:max_tables`, the result `:limits` of each statement,
  `:keep_ms` (how long the old tables are kept) and `:lock` (the connection id
  of the session whose caller's lock the migration runs under, or nil).

  Returns the names applied. After `{:error, _}` with any phase but `:swap` the
  live database is untouched.
  """
  @spec run(Host.t(), String.t(), function(), function(), map(), (non_neg_integer() -> any())) ::
          {:ok, [String.t()], %{held_ms: non_neg_integer()}} | {:error, failure()}
  def run(%Host{} = host, name, plan, ready, options, on_connected) do
    with {:ok, conn} <- prepare(connect(host)) do
      on_connected.(Conn.connection_id(conn))
      run = %{host: host, name: name, id: Hold.id(name), conn: conn, options: options}

      try do
        with :ok <- prepare(settings(run)),
             :ok <- prepare(Hold.run(conn, run.id, left(run))),
             {:ok, _} <- prepare(clear(host, conn, run.id, :all)),
             {:ok, applied} <- prepare(applied(conn, name)),
             {:ok, pending} <- prepare(plan.(applied)) do
          if pending == [],
            do: {:ok, [], %{held_ms: 0}},
            else: hold(run, length(applied), pending, ready)
        end
      after
        Conn.close(conn)
      end
    end
  end

  defp hold(run, position, pending, ready) do
    %{conn: conn, host: host, id: id} = run
    started = System.monotonic_time(:millisecond)

    with :ok <- prepare(Hold.close(conn, id, run.options.deadline)) do
      suffix = Base.encode16(:crypto.strong_rand_bytes(4), case: :lower)
      run = Map.merge(run, %{copy: scratch(host, id, suffix, "c"), old: scratch(host, id, suffix, "k")})

      result =
        with {:ok, live} <- prepare(tables(conn, run.name)),
             {:ok, secret} <- prepare(copy(run, Map.keys(live))),
             :ok <- prepare(apply_files(run, secret, pending)),
             :ok <- prepare(record(run, position, pending)),
             {:ok, tables} <- prepare(result_tables(run, live)),
             {:ok, _} <- prepare(each(tables, &rebuild(run, run.copy, &1))),
             :ok <- prepare(stage(conn, run.old)),
             :ok <- prepare(ready.()),
             :ok <- prepare(still_locked(run)),
             :ok <- swap(run, live, tables) do
          {:ok, Enum.map(pending, & &1.name), %{held_ms: System.monotonic_time(:millisecond) - started}}
        end

      # Nothing after this changes the live tables, so writers need not wait for
      # the clean-up. Nor does it change the outcome: whatever stays behind is
      # found again by its name.
      # A copy that timed out can leave a tiny statement budget on this session.
      # The swap already resets it on the normal path.
      if match?({:error, _}, result) do
        _ = Conn.command(conn, "SET SESSION max_statement_time = 0")
      end

      _ = Hold.open(conn, id)
      _ = clear(host, conn, id, run.options.keep_ms)
      result
    end
  end

  # ---- names -------------------------------------------------------------

  # For example vdb--5f0c…c: the prefix, "--", the database's id (16 hex), 8 random
  # hex and "c" (copy) or "k" (the old tables, kept). Neither form of physical name
  # has "--". Release 0.3 named the old tables' database with "o" and never kept it.
  defp scratch(host, id, suffix, kind), do: "#{host.name_prefix}--#{id}#{suffix}#{kind}"

  @doc "The database id in a scratch name this instance could have made, or nil."
  @spec scratch_id(Host.t(), String.t()) :: String.t() | nil
  def scratch_id(%Host{name_prefix: prefix}, name) do
    case Regex.run(~r/\A#{prefix}--([0-9a-f]{16})[0-9a-f]{8}[cok]\z/, name) do
      [_, id] -> id
      nil -> nil
    end
  end

  # ---- clearing up -------------------------------------------------------

  @doc """
  Removes the leftovers of an interrupted migration of one database, and its
  kept copy once that is older than `keep`, unless a migration of it is running
  (`:in_use`).
  """
  @spec sweep(Host.t(), String.t(), keep()) ::
          {:ok, %{leftover: non_neg_integer(), expired: 0..1}} | :in_use | {:error, Conn.error()}
  def sweep(%Host{} = host, id, keep) do
    alone(host, id, 0, fn _ -> :ok end, &clear(host, &1, id, keep))
    |> case do
      {:error, :held} -> :in_use
      other -> other
    end
  end

  @doc """
  Waits for any migration of the database to end, clears up after it, and
  returns what is applied. This settles a migration whose answer was lost.
  `on_connected` receives the server connection id, so the caller can end it.
  """
  @spec settle(Host.t(), String.t(), non_neg_integer(), (non_neg_integer() -> any())) ::
          {:ok, [Migrations.applied()]} | {:error, term()}
  def settle(%Host{} = host, name, wait_ms, on_connected) do
    id = Hold.id(name)

    alone(host, id, wait_ms, on_connected, fn conn ->
      _ = clear(host, conn, id, :all)
      applied(conn, name)
    end)
  end

  # Runs `fun` on a connection that is the only one migrating the database.
  defp alone(host, id, wait_ms, on_connected, fun) do
    with {:ok, conn} <- connect(host) do
      on_connected.(Conn.connection_id(conn))

      try do
        with :ok <- all(conn, ["SET SESSION lock_wait_timeout = 10"]),
             :ok <- Hold.begin(conn, id, wait_ms),
             do: fun.(conn)
      after
        Conn.close(conn)
      end
    end
  end

  @doc """
  Ends a migration of the database that is under way, clears up after it, and
  keeps any other from starting for as long as `conn` lives. A suspension or a
  deletion does this before it locks or drops the database: a swap that is
  waiting (for a reader, say) is then never made after it returns. Another
  suspension or deletion, or a migration being settled, is waited for instead.
  The kept copy stays for a suspension (`:all`) and goes with a deletion (`0`).
  """
  @spec stop(Host.t(), Conn.t(), String.t(), keep()) :: {:ok, map()} | {:error, :held | Conn.error()}
  def stop(%Host{} = host, conn, name, keep) do
    id = Hold.id(name)

    with :ok <- Hold.take_over(conn, id, System.monotonic_time(:millisecond) + @stop_ms),
         do: clear(host, conn, id, keep)
  end

  @doc """
  Drops the scratch databases and accounts of one database, over a provisioning
  connection, and returns how many there were: `:leftover` of interrupted runs,
  and `:expired` when the kept copy was older than `keep` and went too. A kept
  copy younger than that is left alone. Sessions of an interrupted run are
  ended first; they could only ever reach the scratch database.
  """
  @spec clear(Host.t(), Conn.t(), String.t(), keep()) ::
          {:ok, %{leftover: non_neg_integer(), expired: 0..1}} | {:error, Conn.error()}
  def clear(host, conn, id, keep) do
    like = "LIKE '#{host.name_prefix}--#{id}%'"

    with {:ok, %{rows: users}} <- Conn.command(conn, "SELECT User FROM mysql.global_priv WHERE User #{like}"),
         {:ok, databases} <- scratch_databases(host, conn, id),
         {:ok, kept} <- newest_kept(conn, databases) do
      users = users |> List.flatten() |> Enum.filter(&(scratch_id(host, &1) == id))

      {stay, expired} =
        cond do
          kept == nil -> {[], 0}
          keep == :all or kept.age_ms < keep -> {[kept.database], 0}
          true -> {[], 1}
        end

      databases = databases -- stay

      statements =
        Enum.flat_map(users, &["KILL USER '#{&1}'", "DROP USER IF EXISTS #{account(host, &1)}"]) ++
          Enum.map(databases, &"DROP DATABASE IF EXISTS `#{&1}`")

      with :ok <- all(conn, statements),
           do: {:ok, %{leftover: length(Enum.uniq(users ++ databases)) - expired, expired: expired}}
    end
  end

  defp scratch_databases(host, conn, id) do
    with {:ok, %{rows: rows}} <- Conn.command(conn, "SHOW DATABASES LIKE '#{host.name_prefix}--#{id}%'"),
         do: {:ok, rows |> List.flatten() |> Enum.filter(&(scratch_id(host, &1) == id))}
  end

  # ---- the kept copy -----------------------------------------------------

  # The marker is made beside the place the old tables will be moved to, under
  # another name. The swap gives it its real name, so it is there if and only
  # if the old tables are.
  defp stage(conn, database) do
    all(conn, [
      "CREATE TABLE `#{database}`.#{@staged} (id TINYINT NOT NULL PRIMARY KEY, " <>
        "made_at DATETIME(6) NOT NULL) ENGINE=InnoDB",
      "INSERT INTO `#{database}`.#{@staged} VALUES (1, UTC_TIMESTAMP(6))"
    ])
  end

  defp mark(database), do: "`#{database}`.#{@staged} TO `#{database}`.#{@marker}"

  # Of the scratch databases that hold a marker, the one made last.
  @spec newest_kept(Conn.t(), [String.t()]) :: {:ok, kept() | nil} | {:error, Conn.error()}
  defp newest_kept(conn, databases) do
    sql =
      &"SELECT made_at, TIMESTAMPDIFF(MICROSECOND, made_at, UTC_TIMESTAMP(6)) DIV 1000 FROM `#{&1}`.#{@marker}"

    databases
    |> Enum.filter(&String.ends_with?(&1, "k"))
    |> Enum.reduce_while({:ok, []}, fn database, {:ok, acc} ->
      case Conn.run(conn, sql.(database), [], @metadata) do
        {:ok, %{rows: [[made_at, age_ms]]}} ->
          {:cont, {:ok, [%{database: database, made_at: made_at, age_ms: age_ms} | acc]}}

        # No marker (the swap was never made), or dropped by another session meanwhile.
        {:ok, %{rows: []}} ->
          {:cont, {:ok, acc}}

        {:error, {:engine, code, _}} when code in [1049, 1146] ->
          {:cont, {:ok, acc}}

        {:error, _} = error ->
          {:halt, error}
      end
    end)
    |> case do
      {:ok, []} -> {:ok, nil}
      {:ok, found} -> {:ok, Enum.min_by(found, & &1.age_ms)}
      error -> error
    end
  end

  @doc """
  Describes the database's kept copy, or returns nil: when it was made, the
  migration files applied in it, the first file applied since (`:precedes`, nil
  when the copy is not behind the database, as after a restore) and its size.
  """
  @spec kept(Host.t(), String.t()) :: {:ok, map() | nil} | {:error, Conn.error()}
  def kept(%Host{} = host, name) do
    with {:ok, conn} <- connect(host) do
      try do
        with {:ok, databases} <- scratch_databases(host, conn, Hold.id(name)),
             {:ok, %{} = kept} <- newest_kept(conn, databases),
             {:ok, then} <- applied(conn, kept.database),
             {:ok, now} <- applied(conn, name),
             {:ok, %{rows: [[bytes]]}} <-
               Conn.command(
                 conn,
                 "SELECT COALESCE(SUM(data_length + index_length), 0) FROM information_schema.tables " <>
                   "WHERE table_schema = '#{kept.database}'"
               ) do
          names = Enum.map(then, &elem(&1, 0))

          {:ok,
           %{
             database: kept.database,
             made_at: kept.made_at,
             migrations: names,
             precedes:
               if(List.starts_with?(now, then), do: now |> Enum.drop(length(then)) |> List.first() |> name()),
             size_bytes: integer(bytes)
           }}
        end
      after
        Conn.close(conn)
      end
    end
  end

  defp name(nil), do: nil
  defp name({name, _hash}), do: name

  defp integer(%Decimal{} = d), do: d |> Decimal.round(0) |> Decimal.to_integer()
  defp integer(n) when is_integer(n), do: n

  @doc """
  Puts the kept copy's tables back in place of the live ones, with one RENAME
  TABLE under the write hold, and keeps the live ones as the new kept copy,
  in the scratch database named by `options.suffix`. `ready` and `options` are
  as for `run/6`. Returns the names of the migration files applied in the
  tables now live.

  After `{:error, _}` with any phase but `:swap` nothing has changed.
  """
  @spec restore(Host.t(), String.t(), function(), map(), (non_neg_integer() -> any())) ::
          {:ok, [String.t()]} | {:error, failure()}
  def restore(%Host{} = host, name, ready, options, on_connected) do
    with {:ok, conn} <- prepare(connect(host)) do
      on_connected.(Conn.connection_id(conn))
      run = %{host: host, name: name, id: Hold.id(name), conn: conn, options: options}

      try do
        with :ok <- prepare(settings(run)),
             :ok <- prepare(Hold.run(conn, run.id, left(run))),
             {:ok, _} <- prepare(clear(host, conn, run.id, :all)),
             {:ok, databases} <- prepare(scratch_databases(host, conn, run.id)),
             {:ok, kept} <- prepare(newest_kept(conn, databases)) do
          if kept == nil,
            do: {:error, %{error: :nothing_kept, phase: :prepare}},
            else: put_back(run, kept.database, ready)
        end
      after
        Conn.close(conn)
      end
    end
  end

  defp put_back(%{conn: conn, host: host, id: id, name: name} = run, kept, ready) do
    with :ok <- prepare(Hold.close(conn, id, run.options.deadline)) do
      new = scratch(host, id, run.options.suffix, "k")

      result =
        with {:ok, live} <- prepare(tables(conn, name)),
             {:ok, old} <- prepare(tables(conn, kept)),
             old = Map.keys(old) -- [@marker],
             {:ok, applied} <- prepare(applied(conn, kept)),
             :ok <-
               prepare(
                 all(conn, ["CREATE DATABASE `#{new}` CHARACTER SET utf8mb4 COLLATE utf8mb4_uca1400_ai_ci"])
               ),
             :ok <- prepare(stage(conn, new)),
             # As before a migration's swap: a transaction reading the live tables
             # through an older snapshot must fail, not read on in other tables.
             {:ok, _} <- prepare(each(old, &rebuild(run, kept, &1))),
             :ok <- prepare(ready.()),
             :ok <- prepare(still_locked(run)),
             :ok <- prepare(all(conn, ["SET SESSION max_statement_time = 0"])),
             :ok <- rename(run, exchange(name, Map.keys(live), new, kept, old)) do
          {:ok, Enum.map(applied, &elem(&1, 0))}
        end

      if match?({:error, _}, result) do
        _ = Conn.command(conn, "SET SESSION max_statement_time = 0")
      end

      _ = Hold.open(conn, id)
      # The copy that was put back holds nothing but its marker now, and is not the
      # newest. The new one stays whatever its age, so that a lost answer can be
      # settled by finding it; the reconciler removes it in time.
      _ = clear(host, conn, id, :all)
      result
    end
  end

  # All the live tables leave before the others arrive, so a foreign key always
  # follows the table it belongs to. The marker gets its name in the same statement.
  defp exchange(name, live, old, new, tables) do
    moves =
      Enum.map(live, &"`#{name}`.#{ident(&1)} TO `#{old}`.#{ident(&1)}") ++
        Enum.map(tables, &"`#{new}`.#{ident(&1)} TO `#{name}`.#{ident(&1)}") ++ [mark(old)]

    "RENAME TABLE " <> Enum.join(moves, ", ")
  end

  # The caller's lock is held by another session. If that session has gone, the
  # caller no longer has the database to itself, and its migration stops here.
  # Should the lock be lost after this look, nobody else can take it until this
  # session, which holds the runner lock, has ended (see Hold.lock/2).
  defp still_locked(%{options: %{lock: nil}}), do: :ok

  defp still_locked(%{conn: conn, id: id, options: %{lock: connection_id}}) do
    case Hold.locked_by?(conn, id, connection_id) do
      {:ok, true} -> :ok
      {:ok, false} -> {:error, :lock_lost}
      {:error, _} = error -> error
    end
  end

  # ---- copying -----------------------------------------------------------

  defp connect(host) do
    Conn.connect(
      host,
      Keyword.fetch!(host.provisioner, :username),
      Keyword.fetch!(host.provisioner, :password),
      nil
    )
  end

  # Copied rows must arrive exactly as they are, so nothing is computed or
  # checked again: zero stays zero in an AUTO_INCREMENT column, a date the server
  # would refuse today is kept, and rows go in before the rows they refer to.
  # Strict mode stays on, so a value that would not fit fails the copy.
  #
  # wait_timeout matters when this node vanishes without closing its sockets:
  # the holder is idle while the files run, and the server would otherwise keep
  # the session, and the hold, for eight hours.
  defp settings(%{conn: conn} = run) do
    all(conn, [
      "SET SESSION sql_mode = 'STRICT_ALL_TABLES,NO_AUTO_VALUE_ON_ZERO', time_zone = '+00:00', " <>
        "foreign_key_checks = 0, check_constraint_checks = 0, " <>
        "wait_timeout = #{div(left(run), 1000) + 10}, lock_wait_timeout = #{seconds(run)}, " <>
        "innodb_lock_wait_timeout = #{seconds(run)}"
    ])
  end

  defp copy(%{conn: conn, host: host, name: name, copy: copy, old: old} = run, tables) do
    secret = Base.url_encode64(:crypto.strong_rand_bytes(32), padding: false)

    with {:ok, definitions} <- each(tables, &definition(conn, name, &1)),
         :ok <-
           all(conn, [
             "CREATE DATABASE `#{copy}` CHARACTER SET utf8mb4 COLLATE utf8mb4_uca1400_ai_ci",
             "CREATE DATABASE `#{old}` CHARACTER SET utf8mb4 COLLATE utf8mb4_uca1400_ai_ci",
             "CREATE USER #{account(host, copy)} IDENTIFIED BY '#{secret}' REQUIRE SSL " <>
               "WITH MAX_USER_CONNECTIONS 2 MAX_STATEMENT_TIME #{seconds(run)}",
             "GRANT #{@grants} ON `#{copy}`.* TO #{account(host, copy)}"
           ]),
         # The definitions come from the server but hold text the tenant chose, so
         # they too are run by the account that can only reach the copy.
         :ok <- as_copy(run, secret, &create_tables(&1, definitions)),
         :ok <- same_definitions(conn, copy, tables, definitions),
         {:ok, _} <- each(tables, &copy_rows(run, &1)),
         do: {:ok, secret}
  end

  defp create_tables(conn, definitions) do
    all(conn, [
      "SET SESSION foreign_key_checks = 0, sql_mode = 'STRICT_ALL_TABLES,NO_AUTO_VALUE_ON_ZERO'" | definitions
    ])
  end

  defp definition(conn, database, table) do
    case Conn.command(conn, "SHOW CREATE TABLE `#{database}`.#{ident(table)}") do
      {:ok, %{rows: [[_, create | _]]}} -> {:ok, create}
      {:error, _} = error -> error
    end
  end

  # If the server does not read its own definition back the same, the copy would
  # quietly differ from the original.
  defp same_definitions(conn, copy, tables, definitions) do
    with {:ok, copies} <- each(tables, &definition(conn, copy, &1)) do
      case Enum.find(Enum.zip([tables, definitions, copies]), fn {_, a, b} -> a != b end) do
        nil -> :ok
        {table, _, _} -> {:error, {:uncopyable, table, "its definition does not survive being copied"}}
      end
    end
  end

  defp copy_rows(%{conn: conn, name: name, copy: copy} = run, table) do
    sql =
      "SELECT column_name FROM information_schema.columns WHERE table_schema = ? AND table_name = ? " <>
        "AND COALESCE(generation_expression, '') = '' ORDER BY ordinal_position"

    with {:ok, %{rows: rows}} <- Conn.run(conn, sql, [name, table], @metadata),
         :ok <- in_time(run) do
      # Named columns: SELECT * would leave out invisible ones. Generated columns compute themselves.
      case Enum.map_join(rows, ", ", fn [column] -> ident(column) end) do
        "" ->
          case Conn.command(conn, "SELECT 1 FROM `#{name}`.#{ident(table)} LIMIT 1") do
            {:ok, %{rows: []}} -> {:ok, :empty}
            {:ok, _} -> {:error, {:uncopyable, table, "all its columns are generated"}}
            {:error, _} = error -> error
          end

        columns ->
          Conn.command(conn, [
            "INSERT INTO `#{copy}`.#{ident(table)} (#{columns}) ",
            "SELECT #{columns} FROM `#{name}`.#{ident(table)}"
          ])
      end
    end
  end

  # ---- files -------------------------------------------------------------

  defp apply_files(run, secret, pending) do
    as_copy(run, secret, fn conn ->
      steps = for file <- pending, {sql, n} <- Enum.with_index(file.statements, 1), do: {file.name, n, sql}

      Enum.reduce_while(steps, :ok, fn {file, n, sql}, :ok ->
        with :ok <- in_time(%{run | conn: conn}),
             {:ok, _} <- Conn.run(conn, sql, [], run.options.limits) do
          {:cont, :ok}
        else
          {:error, error} -> {:halt, {:error, %{error: error, phase: {:file, file, n}}}}
        end
      end)
    end)
  end

  # A connection as the temporary account, closed before anything else happens.
  defp as_copy(run, secret, fun) do
    with {:ok, conn} <- Conn.connect(run.host, run.copy, secret, run.copy) do
      try do
        fun.(conn)
      after
        Conn.close(conn)
      end
    end
  end

  # ---- the record --------------------------------------------------------

  defp applied(conn, name) do
    sql = "SELECT name, sha256 FROM `#{name}`.#{Migrations.table()} ORDER BY position"

    case Conn.run(conn, sql, [], @metadata) do
      {:ok, %{rows: rows}} -> {:ok, Enum.map(rows, &List.to_tuple/1)}
      {:error, {:engine, 1146, _}} -> {:ok, []}
      {:error, _} = error -> error
    end
  end

  defp record(%{conn: conn, copy: copy}, position, pending) do
    table = "`#{copy}`.#{Migrations.table()}"

    with {:ok, _} <-
           Conn.command(
             conn,
             "CREATE TABLE IF NOT EXISTS #{table} (position INT UNSIGNED NOT NULL PRIMARY KEY, " <>
               "name VARBINARY(200) NOT NULL UNIQUE, sha256 BINARY(32) NOT NULL, " <>
               "applied_at DATETIME(6) NOT NULL) ENGINE=InnoDB"
           ),
         {:ok, _} <-
           pending
           |> Enum.with_index(position + 1)
           |> each(fn {file, position} ->
             sql = "INSERT INTO #{table} VALUES (?, ?, ?, UTC_TIMESTAMP(6))"
             Conn.run(conn, sql, [position, file.name, file.hash], @metadata)
           end),
         do: :ok
  end

  # ---- the swap ----------------------------------------------------------

  # A database already over its limit may still be migrated, as long as it does not grow.
  defp result_tables(%{conn: conn, copy: copy, options: %{max_tables: max}}, live) do
    count = &length(Map.keys(&1) -- Migrations.reserved_tables())

    with {:ok, tables} <- tables(conn, copy) do
      if max != nil and count.(tables) > max and count.(tables) > count.(live),
        do: {:error, {:too_many_tables, count.(tables), max}},
        else: {:ok, Map.keys(tables)}
    end
  end

  # A transaction that took its snapshot (an export) after a copy was created but
  # before its rows were committed would find that table in place after the swap,
  # and empty, with no error. The server refuses to read a table through a
  # snapshot older than its last rebuild (1412). So every table is rebuilt after
  # its last change: an older snapshot gets that error, and a newer one sees all
  # the rows. This does not make an operator's `mariadb-dump --single-transaction`
  # safe: on MariaDB 12.3.4 one that listed the tables before the swap and read
  # them after exited 0, without the tables the migration added (see the README).
  defp rebuild(%{conn: conn} = run, database, table) do
    with :ok <- in_time(run), do: Conn.command(conn, "ALTER TABLE `#{database}`.#{ident(table)} FORCE")
  end

  defp swap(%{conn: conn, host: host, name: name, copy: copy, old: old} = run, live, tables) do
    with :ok <- prepare(undisturbed(conn, name, live)),
         # The temporary account goes first, so nothing it left running can follow the tables.
         :ok <- prepare(all(conn, ["KILL USER '#{copy}'", "DROP USER #{account(host, copy)}"])),
         :ok <- prepare(all(conn, ["SET SESSION max_statement_time = 0"])) do
      rename(run, exchange(name, Map.keys(live), old, copy, tables))
    end
  end

  # The hold keeps out every writer that asks for it. One that does not (an older
  # release of this library, an operator) would have its writes left behind in the
  # old tables. The server notes when each table last changed, to the second, so
  # some such writes are caught here. This is only a safety net: it cannot see a write
  # in the same second as an earlier one, or one that arrives after it has looked.
  defp undisturbed(conn, name, live) do
    with {:ok, now} <- tables(conn, name) do
      changed =
        Enum.find(Map.keys(Map.merge(live, now)), fn table ->
          case {live[table], now[table]} do
            {nil, _} -> true
            {_, nil} -> true
            # No time means not changed since the server last loaded the table.
            {{created, _}, {created, nil}} -> false
            {same, same} -> false
            _ -> true
          end
        end)

      if changed, do: {:error, {:disturbed, changed}}, else: :ok
    end
  end

  defp rename(run, sql) do
    wait = min(@rename_wait_s, seconds(run))

    case Conn.command(run.conn, ["SET STATEMENT lock_wait_timeout = #{wait} FOR ", sql]) do
      {:ok, _} ->
        :ok

      {:error, {:engine, 1205, _}} ->
        # Readers are in the way. Let the ones that queued up behind us through, then try again.
        if left(run) > 0 do
          Process.sleep(200)
          rename(run, sql)
        else
          {:error, %{error: :readers, phase: :prepare}}
        end

      # The server answered, so it did nothing: a RENAME that fails is undone.
      {:error, {:engine, code, _} = error} when code not in [1317, 1927] ->
        {:error, %{error: error, phase: :prepare}}

      {:error, error} ->
        {:error, %{error: error, phase: :swap}}
    end
  end

  # ---- helpers -----------------------------------------------------------

  # Each table with when it was created and last changed.
  defp tables(conn, name) do
    sql =
      "SELECT table_name, table_type, create_time, update_time FROM information_schema.tables " <>
        "WHERE table_schema = ?"

    with {:ok, %{rows: rows}} <- Conn.run(conn, sql, [name], @metadata) do
      case Enum.find(rows, fn [_, type | _] -> type != "BASE TABLE" end) do
        nil -> {:ok, Map.new(rows, fn [table, _, created, updated] -> {table, {created, updated}} end)}
        [table, type | _] -> {:error, {:uncopyable, table, "it is a #{String.downcase(type)}"}}
      end
    end
  end

  # Gives the statement about to run no more time than the migration has left.
  defp in_time(run) do
    case left(run) do
      0 ->
        {:error, :out_of_time}

      ms ->
        limit = :erlang.float_to_binary(ms / 1000, decimals: 3)
        all(run.conn, ["SET SESSION max_statement_time = #{limit}"])
    end
  end

  defp left(run), do: max(run.options.deadline - System.monotonic_time(:millisecond), 0)
  defp seconds(run), do: max(div(left(run), 1000), 1)

  defp prepare({:error, %{error: _, phase: _}} = failure), do: failure
  defp prepare({:error, error}), do: {:error, %{error: error, phase: :prepare}}
  defp prepare(other), do: other

  defp all(conn, statements) do
    Enum.reduce_while(statements, :ok, fn sql, :ok ->
      case Conn.command(conn, sql) do
        {:ok, _} -> {:cont, :ok}
        {:error, _} = error -> {:halt, error}
      end
    end)
  end

  defp each(items, fun) do
    Enum.reduce_while(items, {:ok, []}, fn item, {:ok, acc} ->
      case fun.(item) do
        {:ok, value} -> {:cont, {:ok, [value | acc]}}
        {:error, _} = error -> {:halt, error}
      end
    end)
    |> case do
      {:ok, acc} -> {:ok, Enum.reverse(acc)}
      error -> error
    end
  end

  defp account(host, copy), do: "'#{Credentials.account_name(copy, :write)}'@'#{host.account_host}'"
  defp ident(name), do: "`" <> String.replace(name, "`", "``") <> "`"
end
