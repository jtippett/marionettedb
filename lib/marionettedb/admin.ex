defmodule MarionetteDB.Admin do
  @moduledoc """
  Central administration: the inventory of every database, inspection,
  read-only SQL across tenant databases, and lifecycle controls.

      admin = MarionetteDB.Admin.Context.new(MyApp.MDB, principal: "alice@example.com",
                capabilities: [:inventory, :read_content, :operate])

      {:ok, %{databases: page, next: cursor}} = MarionetteDB.Admin.list(admin, state: :ready)
      {:ok, result} =
        MarionetteDB.Admin.query(admin, "SELECT COUNT(*) FROM {{a}}.memories", [], databases: %{"a" => id})

  Databases are always named by their MarionetteDB id. Every use of
  `:read_content` and `:operate` is written to the audit log first, and is
  refused if that fails.
  """

  alias MarionetteDB.Admin.Context

  alias MarionetteDB.{
    Audit,
    Error,
    Executor,
    Export,
    Filter,
    Instance,
    Lifecycle,
    Lock,
    Migrator,
    Policy,
    Reconciler,
    Rotation,
    Schema,
    Stats
  }

  alias MarionetteDB.Registry.Record

  @type result(value) :: {:ok, value} | {:error, Error.t()}

  # ---- inventory ---------------------------------------------------------

  @doc """
  One page of the inventory. It reads only the registry, so it works when the
  storage host is down. Sizes are timestamped estimates from background
  measurement.

  Options: `:state` (a state or list; deleted databases are left out unless
  asked for), `:tenant_id`, `:limit` (default 100, at most 1,000) and `:after`
  (the `next` cursor of an earlier page).
  """
  @spec list(Context.t(), keyword()) :: result(%{databases: [map()], next: String.t() | nil})
  def list(%Context{} = context, opts \\ []) do
    with {:ok, instance} <- authorize(context, :inventory) do
      filters = [
        state: Keyword.get(opts, :state, [:provisioning, :ready, :suspended, :pending_deletion, :purging]),
        tenant_id: Keyword.get(opts, :tenant_id),
        host_id: instance.host.id,
        limit: opts |> Keyword.get(:limit, 100) |> max(1) |> min(1_000),
        after: Keyword.get(opts, :after)
      ]

      {records, next} = Instance.registry(instance, :list, [filters])
      {:ok, %{databases: Enum.map(records, &info(&1, instance, context)), next: next}}
    end
  end

  @doc "The inventory entry of one database."
  @spec get(Context.t(), String.t()) :: result(map())
  def get(%Context{} = context, id) do
    with {:ok, instance} <- authorize(context, :inventory),
         {:ok, record} <- Lifecycle.fetch(instance, id) do
      {:ok, info(record, instance, context)}
    end
  end

  @doc "Measures a database's table count and approximate size now, and stores the result."
  @spec stats(Context.t(), String.t()) :: result(map())
  def stats(%Context{} = context, id) do
    with {:ok, instance} <- authorize(context, :inventory),
         {:ok, record} <- live(instance, id) do
      case Stats.measure(instance, [record]) do
        {:ok, [stats]} -> {:ok, stats}
        {:error, _} -> {:error, Error.new(:unavailable, "the storage host could not be reached")}
      end
    end
  end

  # ---- content -----------------------------------------------------------

  @doc "Tables, columns and indexes of one database. Works while the database is suspended."
  @spec describe(Context.t(), String.t()) :: result(map())
  def describe(%Context{} = context, id) do
    with {:ok, instance} <- authorize(context, :read_content),
         :ok <- reader(instance),
         {:ok, record} <- live(instance, id) do
      Audit.run(instance, context.principal, :describe, [id], nil, fn ->
        limits = Schema.limits(admin_limits(instance.policy, []))

        with {:ok, results} <- read(instance, nil, Schema.statements("'#{record.physical_name}'"), limits) do
          {:ok, Schema.build(results)}
        end
      end)
    end
  end

  @doc """
  Runs one read-only statement as the reader account, which can read every
  tenant database and nothing else.

  Name databases by id through `:databases`, a map of placeholder to id; each
  `{{placeholder}}` in the SQL is replaced by that database's quoted physical
  name, so a query can join across tenants. `:database` sets the default
  database for unqualified table names. `:timeout` and `:max_rows` may tighten
  the admin limits.

  The server enforces read-only: the reader account holds only `SELECT`.
  """
  @spec query(Context.t(), String.t(), [term()], keyword()) :: result(MarionetteDB.Result.t())
  def query(%Context{} = context, sql, params \\ [], opts \\ []) when is_binary(sql) and is_list(params) do
    with {:ok, instance} <- authorize(context, :read_content),
         :ok <- reader(instance),
         {:ok, default} <- default_database(instance, Keyword.get(opts, :database)),
         {:ok, names} <- resolve(instance, Keyword.get(opts, :databases, %{})),
         {:ok, sql} <- substitute(sql, names),
         :ok <- read_only(sql),
         :ok <- MarionetteDB.check_params(params, instance.policy) do
      ids =
        Enum.uniq(
          List.wrap(Keyword.get(opts, :database)) ++
            Map.values(Map.new(Keyword.get(opts, :databases, %{}))) ++ named_directly(instance, sql)
        )

      fingerprint = :crypto.hash(:sha256, sql) |> Base.encode16(case: :lower) |> binary_part(0, 16)

      Audit.run(instance, context.principal, :query, ids, "sql:" <> fingerprint, fn ->
        with {:ok, [result]} <- read(instance, default, [{sql, params}], admin_limits(instance.policy, opts)) do
          {:ok, result}
        end
      end)
    end
  end

  # ---- lifecycle ---------------------------------------------------------

  @doc "Stops all use of a database at once on every node: new requests are refused and open sessions are ended."
  @spec suspend(Context.t(), String.t()) :: result(map())
  def suspend(%Context{} = context, id),
    do: operate(context, :suspend, id, &Lifecycle.suspend(&1, id, "suspended by #{context.principal}"))

  @spec resume(Context.t(), String.t()) :: result(map())
  def resume(%Context{} = context, id), do: operate(context, :resume, id, &Lifecycle.resume(&1, id))

  @doc """
  Deletes a database. `confirmation:` must be the database's external key,
  which guards against deleting the wrong id.

  The data is kept for the retention period (`deletion_retention_ms` in the
  policy, 7 days by default, or `retention_ms:` here) and can be brought back
  with `restore/2`. After that it is dropped from the storage host. It remains
  in host backups until those expire.
  """
  @spec delete(Context.t(), String.t(), keyword()) :: result(map())
  def delete(%Context{} = context, id, opts) do
    operate(context, :delete, id, fn instance ->
      retention = Keyword.get(opts, :retention_ms, instance.policy.deletion_retention_ms)

      with {:ok, record} <- Lifecycle.fetch(instance, id),
           :ok <- confirm(record, Keyword.get(opts, :confirmation)) do
        Lifecycle.delete(instance, id, retention)
      end
    end)
  end

  @doc """
  Drops a deleted database from the storage host now, whatever its retention
  period: the database and both its accounts are removed and the record is
  marked deleted. Only a database awaiting deletion (or one whose purge was
  interrupted) can be purged; this cannot be undone.

  This is for an application that keeps its own deletion clock: it sets
  `auto_purge: false` in the policy, so the background worker never purges,
  and calls this when its own retention runs out.
  """
  @spec purge(Context.t(), String.t()) :: result(map())
  def purge(%Context{} = context, id) do
    operate(context, :purge, id, fn instance ->
      with {:ok, record} <- Lifecycle.fetch(instance, id), do: Lifecycle.purge(instance, record)
    end)
  end

  @doc """
  Changes a database's own limits: `max_database_bytes`, `max_tables` and
  `max_write_connections`. `nil` restores the instance default; limits not named
  stay as they are. The connection limit is applied to the server at once (open
  sessions are not affected); the size and table limits take effect at the next
  measurement. An invalid limit raises `ArgumentError`.
  """
  @spec set_limits(Context.t(), String.t(), keyword()) :: result(map())
  def set_limits(%Context{} = context, id, limits) do
    limits = Policy.database_limits!(limits)
    operate(context, :set_limits, id, &Lifecycle.set_limits(&1, id, limits))
  end

  @doc "Undoes a delete within the retention period. The database comes back suspended; `resume/2` reopens it."
  @spec restore(Context.t(), String.t()) :: result(map())
  def restore(%Context{} = context, id), do: operate(context, :restore, id, &Lifecycle.restore(&1, id))

  @doc """
  Gives a database a new password, for when its credentials may have leaked.
  Its open sessions are ended, so a write in flight may report `:outcome_unknown`.
  Nothing else about the database changes.
  """
  @spec rotate_credentials(Context.t(), String.t()) :: result(map())
  def rotate_credentials(%Context{} = context, id),
    do: operate(context, :rotate_credentials, id, &Rotation.rotate(&1, id))

  @doc """
  Moves databases off retired master keys: every database whose password was
  made with a key other than the current `:master_key` gets a new one. Returns
  `%{rotated:, failed:, remaining:}`; call it again while `remaining` is true.

  `:limit` (default 1,000) bounds one call. A storage host takes about 10 ms
  per database. See `MarionetteDB.Credentials` for the whole procedure.
  """
  @spec rotate_outdated(Context.t(), keyword()) :: result(map())
  def rotate_outdated(%Context{} = context, opts \\ []) do
    with {:ok, instance} <- authorize(context, :operate) do
      limit = opts |> Keyword.get(:limit, 1_000) |> max(1)

      Audit.run(instance, context.principal, :rotate_outdated, [], "limit:#{limit}", fn ->
        {:ok, Rotation.rotate_outdated(instance, limit)}
      end)
    end
  end

  @doc """
  Writes a logical dump of the database to a configured destination and returns
  `%{location:, tables:, rows:, max_statement_bytes:}`. The database stays in
  use while the export runs. See `MarionetteDB.Export`.
  """
  @spec export(Context.t(), String.t(), term()) :: result(map())
  def export(%Context{} = context, id, destination) do
    with {:ok, instance} <- authorize(context, :operate) do
      Audit.run(instance, context.principal, :export, [id], "destination:#{inspect(destination)}", fn ->
        Export.run(instance, id, destination)
      end)
    end
  end

  @doc """
  Describes the database's kept copy: the tables its last migration replaced,
  which stay on the storage host for `migration_keep_ms` (7 days) so that
  `undo_migration/2` can put them back. Returns `nil` when there is none.

    * `:made_at` - when the copy was made (UTC), which is when the migration's swap happened.
    * `:migrations` - the names of the migration files applied in the copy.
    * `:precedes` - the first file applied to the database since, which is the first one
      `undo_migration/2` would take back. `nil` when the copy is not an earlier state of
      the database: after an undo it holds the later one.
    * `:size_bytes` - its approximate size.
    * `:physical_name` - the copy's database on the server, for a caller with `:read_content`.

  There is at most one kept copy per database: a later migration replaces it,
  and so does an undo. It is a database of its own on the server, named the
  host's `:name_prefix`, `--`, 16 hex digits that identify the database, 8 random
  hex digits and `k` (for example `vdb--5f0c2a9e41d87b3600c1e2f3k`, as the regular
  expression `^<prefix>--[0-9a-f]{24}k$`). The tenant's accounts hold no grant on
  it and tenant SQL cannot name it; it counts towards no limit of the tenant's,
  and is left out of exports. It does take space on the host. Purging the
  database removes it; suspending or deleting it does not.
  """
  @spec kept_copy(Context.t(), String.t()) :: result(map() | nil)
  def kept_copy(%Context{} = context, id) do
    with {:ok, instance} <- authorize(context, :inventory),
         {:ok, record} <- live(instance, id) do
      case instance.adapter.kept_copy(instance.host, record.physical_name) do
        {:ok, nil} ->
          {:ok, nil}

        {:ok, kept} ->
          base = Map.take(kept, [:made_at, :migrations, :precedes, :size_bytes])

          {:ok,
           if(Context.can?(context, :read_content),
             do: Map.put(base, :physical_name, kept.database),
             else: base
           )}

        {:error, _} ->
          {:error, Error.new(:unavailable, "the storage host could not be reached")}
      end
    end
  end

  @doc """
  Discards every write made since the database's last migration, by putting the
  kept copy's tables back in place of the current ones. The record of applied
  migrations goes back with them, so `MarionetteDB.migrations/2` matches the
  tables again, and a later `migrate/4` applies the files that were taken back.
  Returns `%{migrations: names}`, the files applied in the tables now in place.

  The exchange is one `RENAME TABLE`, made under the write hold and the
  migration lock, as a migration's swap is: every write is either in the tables
  that leave or refused. The tables that leave are not dropped. They become the
  new kept copy, so a second `undo_migration/2` undoes the first, once: the two
  states change places each time.

  `:not_found` means there is no kept copy: the database was never migrated, or
  the copy is older than `migration_keep_ms` and was removed. `:conflict` means
  another caller holds the migration lock, or the database is being deleted. A
  suspended database can be put back. If the answer is lost the result is
  looked up, as for a migration; `:outcome_unknown` means even that failed, and
  `kept_copy/2` then shows which state is in place.

  The work is limited by `migration_timeout_ms`, and takes time in proportion to
  the kept copy's size: its tables are rebuilt first, so that a read transaction
  that began before the exchange fails with `:conflict` instead of reading both
  states.
  """
  @spec undo_migration(Context.t(), String.t()) :: result(%{migrations: [String.t()]})
  def undo_migration(%Context{} = context, id) do
    with {:ok, instance} <- authorize(context, :operate) do
      Audit.run(instance, context.principal, :undo_migration, [id], nil, fn ->
        policy = instance.policy

        limits = %{
          timeout_ms: policy.migration_timeout_ms,
          max_rows: policy.max_rows,
          max_result_bytes: policy.max_result_bytes,
          cancel_grace_ms: policy.cancel_grace_ms
        }

        with {:ok, %Record{state: state} = record} when state in [:ready, :suspended] <- live(instance, id),
             {:ok, result} <- Lock.run(instance, record, fn -> Migrator.undo(instance, record, limits) end),
             {:ok, names} <- result do
          {:ok, %{migrations: names}}
        else
          {:ok, %Record{}} -> {:error, Error.new(:conflict, "the database is being deleted")}
          {:error, _} = error -> error
        end
      end)
    end
  end

  @doc "Runs the reconciler now and returns its findings. See `MarionetteDB.Reconciler`."
  @spec reconcile(Context.t()) :: result([map()])
  def reconcile(%Context{} = context) do
    with {:ok, instance} <- authorize(context, :operate) do
      Audit.run(instance, context.principal, :reconcile, [], nil, fn -> Reconciler.run(instance) end)
    end
  end

  # ---- registry outages ---------------------------------------------------
  # Every public call answers with a tagged tuple even when the registry is down.

  defoverridable list: 2,
                 get: 2,
                 stats: 2,
                 describe: 2,
                 query: 4,
                 suspend: 2,
                 resume: 2,
                 delete: 3,
                 purge: 2,
                 set_limits: 3,
                 restore: 2,
                 export: 3,
                 reconcile: 1,
                 kept_copy: 2,
                 undo_migration: 2,
                 rotate_credentials: 2,
                 rotate_outdated: 2

  def rotate_credentials(a0, a1) do
    super(a0, a1)
  rescue
    MarionetteDB.RegistryError -> MarionetteDB.RegistryError.unavailable()
  end

  def rotate_outdated(a0, a1) do
    super(a0, a1)
  rescue
    MarionetteDB.RegistryError -> MarionetteDB.RegistryError.unavailable()
  end

  def list(a0, a1) do
    super(a0, a1)
  rescue
    MarionetteDB.RegistryError -> MarionetteDB.RegistryError.unavailable()
  end

  def get(a0, a1) do
    super(a0, a1)
  rescue
    MarionetteDB.RegistryError -> MarionetteDB.RegistryError.unavailable()
  end

  def stats(a0, a1) do
    super(a0, a1)
  rescue
    MarionetteDB.RegistryError -> MarionetteDB.RegistryError.unavailable()
  end

  def describe(a0, a1) do
    super(a0, a1)
  rescue
    MarionetteDB.RegistryError -> MarionetteDB.RegistryError.unavailable()
  end

  def query(a0, a1, a2, a3) do
    super(a0, a1, a2, a3)
  rescue
    MarionetteDB.RegistryError -> MarionetteDB.RegistryError.unavailable()
  end

  def suspend(a0, a1) do
    super(a0, a1)
  rescue
    MarionetteDB.RegistryError -> MarionetteDB.RegistryError.unavailable()
  end

  def resume(a0, a1) do
    super(a0, a1)
  rescue
    MarionetteDB.RegistryError -> MarionetteDB.RegistryError.unavailable()
  end

  def delete(a0, a1, a2) do
    super(a0, a1, a2)
  rescue
    MarionetteDB.RegistryError -> MarionetteDB.RegistryError.unavailable()
  end

  def restore(a0, a1) do
    super(a0, a1)
  rescue
    MarionetteDB.RegistryError -> MarionetteDB.RegistryError.unavailable()
  end

  def purge(a0, a1) do
    super(a0, a1)
  rescue
    MarionetteDB.RegistryError -> MarionetteDB.RegistryError.unavailable()
  end

  def set_limits(a0, a1, a2) do
    super(a0, a1, a2)
  rescue
    MarionetteDB.RegistryError -> MarionetteDB.RegistryError.unavailable()
  end

  def export(a0, a1, a2) do
    super(a0, a1, a2)
  rescue
    MarionetteDB.RegistryError -> MarionetteDB.RegistryError.unavailable()
  end

  def reconcile(a0) do
    super(a0)
  rescue
    MarionetteDB.RegistryError -> MarionetteDB.RegistryError.unavailable()
  end

  def kept_copy(a0, a1) do
    super(a0, a1)
  rescue
    MarionetteDB.RegistryError -> MarionetteDB.RegistryError.unavailable()
  end

  def undo_migration(a0, a1) do
    super(a0, a1)
  rescue
    MarionetteDB.RegistryError -> MarionetteDB.RegistryError.unavailable()
  end

  # ---- helpers -----------------------------------------------------------

  defp operate(context, action, id, fun) do
    with {:ok, instance} <- authorize(context, :operate) do
      Audit.run(instance, context.principal, action, [id], nil, fn ->
        with {:ok, %Record{} = record} <- fun.(instance), do: {:ok, info(record, instance, context)}
      end)
    end
  end

  defp authorize(%Context{} = context, capability) do
    if Context.can?(context, capability),
      do: {:ok, Instance.fetch!(context.instance)},
      else: {:error, Error.new(:forbidden, "this administrator lacks the #{capability} capability")}
  end

  defp reader(%Instance{host: %{reader: nil}}),
    do: {:error, Error.new(:unavailable, "no reader account is configured for the storage host")}

  defp reader(_), do: :ok

  # A database whose data still exists on the host.
  defp live(instance, id) do
    case Lifecycle.fetch(instance, id) do
      {:ok, %Record{state: state} = record} when state in [:ready, :suspended, :pending_deletion] ->
        {:ok, record}

      {:ok, %Record{state: :provisioning}} ->
        {:error, Error.new(:unavailable, "the database is still being created")}

      _ ->
        {:error, Error.new(:not_found, "no such database")}
    end
  end

  defp default_database(_instance, nil), do: {:ok, nil}

  defp default_database(instance, id) do
    with {:ok, record} <- live(instance, id), do: {:ok, record.physical_name}
  end

  defp resolve(instance, databases) do
    Enum.reduce_while(databases, {:ok, %{}}, fn {placeholder, id}, {:ok, acc} ->
      case live(instance, id) do
        {:ok, record} -> {:cont, {:ok, Map.put(acc, to_string(placeholder), record.physical_name)}}
        error -> {:halt, error}
      end
    end)
  end

  defp substitute(sql, names) do
    case Filter.substitute(sql, names) do
      {:ok, sql} ->
        {:ok, sql}

      {:error, key} ->
        {:error, Error.new(:invalid_sql, "no database was given for the placeholder {{#{key}}}")}
    end
  end

  # Databases the SQL names by physical name rather than through a placeholder
  # still belong in the audit entry.
  defp named_directly(instance, sql) do
    ~r/#{instance.host.name_prefix}(?:[0-9a-f]{24}|-[a-z0-9]+)/
    |> Regex.scan(sql)
    |> List.flatten()
    |> Enum.uniq()
    |> Enum.flat_map(fn name ->
      case Instance.registry(instance, :list, [[physical_name: name, limit: 1]]) do
        {[%Record{id: id}], _} -> [id]
        _ -> []
      end
    end)
  end

  defp read_only(sql) do
    case Filter.classify(sql) do
      {:ok, :read} -> :ok
      {:ok, _} -> {:error, Error.new(:unsupported_sql, "administrative SQL is read-only")}
      {:error, reason} -> {:error, Error.new(:unsupported_sql, reason)}
    end
  end

  defp read(instance, database, statements, limits) do
    Executor.run_service(instance, limits, fn on_connected ->
      instance.adapter.service_execute(instance.host, :reader, database, statements, limits, on_connected)
    end)
  end

  defp admin_limits(policy, opts) do
    %{
      timeout_ms: tighten(opts[:timeout], policy.admin_query_timeout_ms),
      max_rows: tighten(opts[:max_rows], policy.admin_max_rows),
      max_result_bytes: policy.admin_max_result_bytes,
      cancel_grace_ms: policy.cancel_grace_ms
    }
  end

  defp tighten(requested, limit) when is_integer(requested) and requested > 0, do: min(requested, limit)
  defp tighten(_, limit), do: limit

  defp confirm(%Record{external_key: key}, key), do: :ok

  defp confirm(_, _),
    do:
      {:error,
       Error.new(:forbidden, "the confirmation does not match the database's key; nothing was deleted")}

  defp info(%Record{} = record, instance, context) do
    limits = Policy.for_database(instance.policy, record)

    base = %{
      id: record.id,
      tenant_id: record.tenant_id,
      key: record.external_key,
      state: record.state,
      host_id: record.host_id,
      created_at: record.created_at,
      last_access_at: record.last_access_at,
      purge_after: record.purge_after,
      table_count: record.table_count,
      size_bytes: record.size_bytes,
      allocated_bytes: record.allocated_bytes,
      stats_at: record.stats_at,
      credential_version: record.credential_version,
      current_key: record.key_id == instance.key_id,
      limits: Map.take(limits, [:max_database_bytes, :max_tables, :max_write_connections]),
      over_quota: Stats.over(instance.policy, record),
      restricted: instance.policy.quota_action == :restrict and Stats.over(instance.policy, record) != [],
      note: record.last_error
    }

    # The physical name is only useful to someone who may read content directly.
    if Context.can?(context, :read_content),
      do: Map.put(base, :physical_name, record.physical_name),
      else: base
  end
end
