defmodule VirtualDB do
  @moduledoc """
  Private, persistent SQL databases on a shared MariaDB server, one per logical
  key (for example one per conversation thread).

      children = [
        {VirtualDB,
         name: MyApp.VDB,
         registry: {VirtualDB.Registry.Ecto, MyApp.Repo},
         master_key: master_key,
         host: [id: "db-a", hostname: "db-a.internal", provisioner: [...], canceller: [...]]}
      ]

      context = VirtualDB.Context.new(MyApp.VDB, tenant_id: "acme")
      {:ok, db} = VirtualDB.open(context, "thread-123", create: true)
      {:ok, result} = VirtualDB.query(db, context, "SELECT * FROM memories WHERE id = ?", [1])

  Every call returns `{:ok, value}` or `{:error, %VirtualDB.Error{}}`. Nothing
  holds a connection between calls, and agents cannot rely on session state.
  """

  alias VirtualDB.{
    AccessTracker,
    Cache,
    Context,
    Error,
    Executor,
    Filter,
    Handle,
    Instance,
    Provisioner,
    Result
  }

  alias VirtualDB.Registry.Record

  @type db :: Handle.t()

  def child_spec(opts) do
    %{
      id: {__MODULE__, Keyword.fetch!(opts, :name)},
      start: {__MODULE__, :start_link, [opts]},
      type: :supervisor
    }
  end

  @doc """
  Starts an instance.

    * `:name` (required) - an atom identifying the instance.
    * `:registry` (required) - `{module, handle}` implementing `VirtualDB.Registry`.
    * `:host` (required) - a `VirtualDB.Host` or its options.
    * `:master_key` (required) - at least 32 bytes, from the application's secret store.
    * `:policy` - `VirtualDB.Policy` options.
    * `:check_host` - verify the storage host's configuration at start (default true).
  """
  def start_link(opts), do: VirtualDB.Supervisor.start_link(opts)

  @doc """
  Finds the database for `key` within the context's tenant. With `create: true`
  it is created if it does not exist. Opening reserves nothing.
  """
  @spec open(Context.t(), String.t(), keyword()) :: {:ok, db()} | {:error, Error.t()}
  def open(%Context{} = context, key, opts \\ []) when is_binary(key) do
    instance = Instance.fetch!(context.instance)

    with :ok <- check_key(context, key) do
      case Cache.by_key(instance, context.tenant_id, key) do
        {:ok, record} ->
          with :ok <- usable(record), do: {:ok, handle(record)}

        :error ->
          cond do
            not Keyword.get(opts, :create, false) ->
              {:error, Error.new(:not_found, "no such database")}

            not context.can_create ->
              {:error, Error.new(:forbidden, "this caller may not create databases")}

            true ->
              with {:ok, record} <- Provisioner.create(instance, context.tenant_id, key),
                   do: {:ok, handle(record)}
          end
      end
    end
  end

  @doc """
  Runs one statement.

  Options may only tighten the instance policy: `:timeout` (milliseconds) and `:max_rows`.
  """
  @spec query(db(), Context.t(), String.t(), [term()], keyword()) :: {:ok, Result.t()} | {:error, Error.t()}
  def query(%Handle{} = db, %Context{} = context, sql, params \\ [], opts \\ [])
      when is_binary(sql) and is_list(params) do
    instance = Instance.fetch!(context.instance)
    policy = instance.policy

    with {:ok, kind} <- filter(sql, policy),
         :ok <- check_params(params, policy),
         {:ok, [result]} <-
           execute(
             instance,
             db,
             context,
             :single,
             [{sql, params}],
             kind,
             limits(policy, opts, policy.query_timeout_ms)
           ) do
      {:ok, result}
    end
  end

  @doc """
  Runs a list of `{sql, params}` statements in one transaction. Any failure rolls
  everything back. DDL is not allowed, because MariaDB commits around it.
  """
  @spec transaction(db(), Context.t(), [{String.t(), [term()]}], keyword()) ::
          {:ok, [Result.t()]} | {:error, Error.t()}
  def transaction(%Handle{} = db, %Context{} = context, statements, opts \\ []) when is_list(statements) do
    instance = Instance.fetch!(context.instance)
    policy = instance.policy

    with :ok <- check_count(statements, policy),
         {:ok, kinds} <- filter_all(statements, policy) do
      kind = if Enum.all?(kinds, &(&1 == :read)), do: :read, else: :write

      execute(
        instance,
        db,
        context,
        :transaction,
        statements,
        kind,
        limits(policy, opts, policy.transaction_timeout_ms)
      )
    end
  end

  @doc "Returns the database's tables with their columns and indexes, and the SQL dialect."
  @spec describe(db(), Context.t()) :: {:ok, map()} | {:error, Error.t()}
  def describe(%Handle{} = db, %Context{} = context) do
    instance = Instance.fetch!(context.instance)
    policy = instance.policy

    # Built here, not by the caller, so these bypass the filter. Both are scoped to
    # the tenant's own database; an unscoped information_schema query scans every database.
    statements = [
      {"SELECT table_name, column_name, column_type, is_nullable, column_default, column_key, extra " <>
         "FROM information_schema.columns WHERE table_schema = DATABASE() ORDER BY table_name, ordinal_position",
       []},
      {"SELECT table_name, index_name, non_unique, column_name FROM information_schema.statistics " <>
         "WHERE table_schema = DATABASE() ORDER BY table_name, index_name, seq_in_index", []},
      {"SELECT VERSION()", []}
    ]

    limits = %{
      limits(policy, [], policy.query_timeout_ms)
      | max_rows: 50_000,
        max_result_bytes: 16 * 1_048_576
    }

    with {:ok, [columns, indexes, version]} <-
           execute(instance, db, context, :batch, statements, :read, limits) do
      index_map =
        indexes.rows
        |> Enum.group_by(fn [table, _, _, _] -> table end)
        |> Map.new(fn {table, rows} ->
          {table,
           rows
           |> Enum.chunk_by(fn [_, name, _, _] -> name end)
           |> Enum.map(fn [[_, name, non_unique, _] | _] = group ->
             %{name: name, unique: non_unique == 0, columns: Enum.map(group, &List.last/1)}
           end)}
        end)

      tables =
        columns.rows
        |> Enum.chunk_by(&hd/1)
        |> Enum.map(fn [[table | _] | _] = rows ->
          %{
            name: table,
            columns:
              Enum.map(rows, fn [_, name, type, nullable, default, key, extra] ->
                %{
                  name: name,
                  type: type,
                  nullable: nullable == "YES",
                  default: default,
                  key: key,
                  extra: extra
                }
              end),
            indexes: Map.get(index_map, table, [])
          }
        end)

      [[version]] = version.rows
      {:ok, %{dialect: "MariaDB", version: version, tables: tables}}
    end
  end

  # ---- execution ---------------------------------------------------------

  defp execute(instance, db, context, mode, statements, kind, limits, repaired? \\ false, fresh? \\ false) do
    started = System.monotonic_time()

    with {:ok, record} <- record(instance, db, context, fresh?) do
      case Executor.run(instance, record, mode, statements, kind, limits) do
        {:login_refused, _code} when not fresh? ->
          # Our cached record may be stale, or the tenant damaged its own account. Re-read and decide.
          execute(instance, db, context, mode, statements, kind, limits, repaired?, true)

        {:login_refused, _code} when not repaired? ->
          # The registry says ready but the host refuses the login: repair and try once more.
          with :ok <- Provisioner.repair(instance, record) do
            execute(instance, db, context, mode, statements, kind, limits, true, true)
          end

        {:login_refused, code} ->
          {:error, Error.new(:unavailable, "the storage host refused the connection", code)}

        outcome ->
          AccessTracker.touch(instance, record.id)
          emit(instance, mode, kind, outcome, started)
          outcome
      end
    end
  end

  defp record(instance, %Handle{id: id}, context, fresh?) do
    case Cache.by_id(instance, id, fresh: fresh?) do
      {:ok, %Record{} = record} ->
        # The record, not the handle, is the authority on ownership.
        cond do
          record.tenant_id != context.tenant_id ->
            {:error, Error.new(:not_found, "no such database")}

          not Context.allows?(context, record.external_key) ->
            {:error, Error.new(:forbidden, "this caller may not use this database")}

          true ->
            with :ok <- usable(record), do: {:ok, record}
        end

      :error ->
        {:error, Error.new(:not_found, "no such database")}
    end
  end

  defp usable(%Record{state: :ready}), do: :ok

  defp usable(%Record{state: :provisioning}),
    do: {:error, Error.new(:unavailable, "the database is still being created")}

  defp usable(%Record{state: :suspended}), do: {:error, Error.new(:forbidden, "the database is suspended")}
  defp usable(%Record{}), do: {:error, Error.new(:not_found, "no such database")}

  defp handle(%Record{} = record),
    do: %Handle{id: record.id, tenant_id: record.tenant_id, external_key: record.external_key}

  defp emit(instance, mode, kind, outcome, started) do
    result =
      case outcome do
        {:ok, _} -> :ok
        {:error, %Error{category: category}} -> category
      end

    :telemetry.execute(
      [:virtualdb, :execute, :stop],
      %{duration: System.monotonic_time() - started},
      %{instance: instance.name, mode: mode, kind: kind, result: result}
    )
  end

  # ---- validation --------------------------------------------------------

  defp check_key(context, key) do
    cond do
      key == "" or byte_size(key) > 255 ->
        {:error, Error.new(:invalid_sql, "the database key must be 1 to 255 bytes")}

      not Context.allows?(context, key) ->
        {:error, Error.new(:forbidden, "this caller may not use this database")}

      true ->
        :ok
    end
  end

  defp filter(sql, policy) do
    if byte_size(sql) > policy.max_sql_bytes do
      {:error, Error.new(:unsupported_sql, "the statement is larger than #{policy.max_sql_bytes} bytes")}
    else
      case Filter.classify(sql) do
        {:ok, kind} -> {:ok, kind}
        {:error, reason} -> {:error, Error.new(:unsupported_sql, reason)}
      end
    end
  end

  defp filter_all(statements, policy) do
    Enum.reduce_while(statements, {:ok, []}, fn
      {sql, params}, {:ok, kinds} when is_binary(sql) and is_list(params) ->
        with {:ok, kind} <- filter(sql, policy), :ok <- check_params(params, policy) do
          if kind == :ddl,
            do:
              {:halt,
               {:error,
                Error.new(:unsupported_sql, "DDL cannot run inside a transaction; run it with query/4")}},
            else: {:cont, {:ok, [kind | kinds]}}
        else
          error -> {:halt, error}
        end

      _, _ ->
        {:halt, {:error, Error.new(:invalid_sql, "each statement must be a {sql, params} tuple")}}
    end)
  end

  defp check_count(statements, policy) do
    cond do
      statements == [] ->
        {:error, Error.new(:invalid_sql, "a transaction needs at least one statement")}

      length(statements) > policy.max_transaction_statements ->
        {:error,
         Error.new(
           :quota_exceeded,
           "a transaction may contain at most #{policy.max_transaction_statements} statements"
         )}

      true ->
        :ok
    end
  end

  defp check_params(params, policy) do
    cond do
      length(params) > policy.max_params ->
        {:error, Error.new(:quota_exceeded, "at most #{policy.max_params} parameters are allowed")}

      not Enum.all?(params, &param?/1) ->
        {:error,
         Error.new(
           :invalid_sql,
           "parameters must be numbers, strings, booleans, nil, Decimal, or date and time values"
         )}

      params |> Enum.map(&param_bytes/1) |> Enum.sum() > policy.max_param_bytes ->
        {:error,
         Error.new(:quota_exceeded, "parameters are larger than #{policy.max_param_bytes} bytes in total")}

      true ->
        :ok
    end
  end

  defp param?(p) when is_integer(p) or is_float(p) or is_binary(p) or is_boolean(p) or is_nil(p), do: true
  defp param?(%mod{}) when mod in [Decimal, Date, Time, NaiveDateTime, DateTime], do: true
  defp param?(_), do: false

  defp param_bytes(p) when is_binary(p), do: byte_size(p)
  defp param_bytes(_), do: 8

  defp limits(policy, opts, default_timeout) do
    %{
      timeout_ms: tighten(opts[:timeout], default_timeout),
      max_rows: tighten(opts[:max_rows], policy.max_rows),
      max_result_bytes: policy.max_result_bytes,
      cancel_grace_ms: policy.cancel_grace_ms
    }
  end

  defp tighten(requested, limit) when is_integer(requested) and requested > 0, do: min(requested, limit)
  defp tighten(_, limit), do: limit
end
