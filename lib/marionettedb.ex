defmodule MarionetteDB do
  @moduledoc """
  Private, persistent SQL databases on a shared MariaDB server, one per logical
  key (for example one per conversation thread).

      children = [
        {MarionetteDB,
         name: MyApp.MDB,
         registry: {MarionetteDB.Registry.Ecto, MyApp.Repo},
         master_key: master_key,
         host: [id: "db-a", hostname: "db-a.internal", provisioner: [...], canceller: [...]]}
      ]

      context = MarionetteDB.Context.new(MyApp.MDB, tenant_id: "acme")
      {:ok, db} = MarionetteDB.open(context, "thread-123", create: true)
      {:ok, result} = MarionetteDB.query(db, context, "SELECT * FROM memories WHERE id = ?", [1])

  Every call returns `{:ok, value}` or `{:error, %MarionetteDB.Error{}}`. Nothing
  holds a connection between calls, and agents cannot rely on session state.

  Each database has two accounts on the server: a read-write one and a
  read-only one that holds only `SELECT`. A call uses the read-write account
  unless it passes `access: :read`. A write that may have to be repeated takes
  a `retry_key:`; see `transaction/4`.
  """

  alias MarionetteDB.{
    AccessTracker,
    Cache,
    Context,
    Error,
    Executor,
    Filter,
    Handle,
    Instance,
    Lock,
    Migrations,
    Migrator,
    Policy,
    Provisioner,
    Result,
    RetryKey,
    Schema,
    Stats
  }

  alias MarionetteDB.Registry.Record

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
    * `:registry` (required) - `{module, handle}` implementing `MarionetteDB.Registry`.
    * `:host` (required) - a `MarionetteDB.Host` or its options.
    * `:master_key` (required) - at least 32 bytes, from the application's secret store.
    * `:previous_master_keys` - keys being retired, kept only until
      `MarionetteDB.Admin.rotate_outdated/2` has moved every database off them.
      See `MarionetteDB.Credentials`.
    * `:policy` - `MarionetteDB.Policy` options.
    * `:check_host` - verify the storage host's configuration at start (default true).
  """
  def start_link(opts), do: MarionetteDB.Supervisor.start_link(opts)

  @doc """
  Finds the database for `key` within the context's tenant. With `create: true`
  it is created if it does not exist. Opening reserves nothing.

  Options that apply only when the database is created:

    * `:name` - its name on the server, in place of a random one: the host's
      `:name_prefix`, `-`, then lowercase letters and digits, 64 bytes at most
      (for example `"vdb-orders"`). A name is never used twice, even after its
      database is purged. A name in use gives `:conflict`.
    * `:limits` - the database's own `max_database_bytes`, `max_tables` and
      `max_write_connections`, in place of the policy's. See `MarionetteDB.Policy`.

  An invalid name or limit raises `ArgumentError`.
  """
  @spec open(Context.t(), String.t(), keyword()) :: {:ok, db()} | {:error, Error.t()}
  def open(%Context{} = context, key, opts \\ []) when is_binary(key) do
    instance = Instance.fetch!(context.instance)
    creation = creation_options(instance, opts)

    with :ok <- check_key(context, key) do
      create? = Keyword.get(opts, :create, false)

      case lookup(instance, context.tenant_id, key) do
        {:ok, %Record{state: state}} when state in [:pending_deletion, :purging] and create? ->
          {:error, Error.new(:conflict, "a database with this key was deleted and has not been purged yet")}

        {:ok, %Record{state: :provisioning}} when create? ->
          # Another caller is creating it, or one died trying. Wait, and take over if it stalled.
          if context.can_create,
            do: instance |> Provisioner.wait(context.tenant_id, key) |> opened(context, key),
            else: {:error, Error.new(:unavailable, "the database is still being created")}

        {:ok, record} ->
          opened({:ok, record}, context, key)

        :error ->
          cond do
            not create? ->
              {:error, Error.new(:not_found, "no such database")}

            not context.can_create ->
              {:error, Error.new(:forbidden, "this caller may not create databases")}

            true ->
              instance |> Provisioner.create(context.tenant_id, key, creation) |> opened(context, key)
          end
      end
    end
  end

  defp creation_options(instance, opts) do
    name =
      case Keyword.fetch(opts, :name) do
        :error ->
          nil

        {:ok, name} ->
          case MarionetteDB.Credentials.chosen_name(name, instance.host.name_prefix) do
            {:ok, name} -> name
            {:error, message} -> raise ArgumentError, message
          end
      end

    [name: name, limits: Policy.database_limits!(Keyword.get(opts, :limits, []))]
  end

  # A cached record that is not ready may be out of date: a database resumed or
  # purged on another node should be seen here straight away.
  defp lookup(instance, tenant_id, key) do
    case Cache.by_key(instance, tenant_id, key) do
      {:ok, %Record{state: state}} when state != :ready -> Cache.by_key(instance, tenant_id, key, fresh: true)
      other -> other
    end
  end

  defp opened({:ok, %Record{} = record}, context, key) do
    # A registry that compares text loosely (ignoring case, say) could return
    # another tenant's record. The handle is only given for an exact match.
    if record.tenant_id == context.tenant_id and record.external_key == key do
      with :ok <- usable(record), do: {:ok, handle(record)}
    else
      {:error, Error.new(:conflict, "this key is too similar to an existing one")}
    end
  end

  defp opened({:error, _} = error, _context, _key), do: error

  @doc """
  Runs one statement.

  Options:

    * `:access` - `:write` (default) runs it as the database's read-write
      account; `:read` as its read-only account, which holds only `SELECT`, so
      the server refuses anything else with `:forbidden`. The read-only account
      may hold several connections at once (`max_read_connections`), the
      read-write one usually one.
    * `:retry_key` - a string of 1 to 128 bytes that makes a write safe to
      repeat. See `transaction/4`. For a schema statement (`CREATE`, `ALTER`,
      `DROP`, `TRUNCATE`, `RENAME`), which the server commits by itself, it is
      best effort: the key is recorded just after the statement runs, so a
      connection lost in between leaves it unrecorded and a retry runs the
      statement again.
    * `:timeout` (milliseconds) and `:max_rows`, which may only tighten the policy.
  """
  @spec query(db(), Context.t(), String.t(), [term()], keyword()) :: {:ok, Result.t()} | {:error, Error.t()}
  def query(%Handle{} = db, %Context{} = context, sql, params \\ [], opts \\ [])
      when is_binary(sql) and is_list(params) do
    instance = Instance.fetch!(context.instance)
    policy = instance.policy

    with {:ok, access, retry_key} <- request_options(opts),
         {:ok, kind} <- filter(sql, policy),
         :ok <- check_params(params, policy),
         {:ok, [result]} <-
           execute(instance, db, context, %{
             mode: :single,
             statements: [{sql, params}],
             kind: kind,
             limits: limits(policy, opts, policy.query_timeout_ms, access),
             retry_key: retry_key
           }) do
      {:ok, result}
    end
  end

  @doc """
  Runs a list of `{sql, params}` statements in one transaction. Any failure rolls
  everything back. DDL is not allowed, because MariaDB commits around it.

  Options are those of `query/5`.

  ## Retry keys

  A write whose answer is lost returns `:outcome_unknown`: it was either wholly
  applied or not at all. Give a `:retry_key` and the caller can simply repeat
  the call with the same key. The key is stored in the tenant's own database,
  in the same transaction as the write, together with the write's result, so:

    * if the first call committed, the repeat runs nothing and answers the
      first call's stored result;
    * if it did not, the repeat runs the write as new;
    * if the first call is still running, the repeat waits for it.

  A recorded key is answered even when the database has since gone over its
  quota; only a key not recorded yet is refused for size.

  Using a key again for a different request returns `:conflict`. Keys are kept
  for at least `retry_key_retention_ms` (24 hours by default); older ones are
  removed a hundred at a time by later keyed writes to the same database, after
  which the key is forgotten and a repeat runs again. A result larger than
  `max_retry_result_bytes` (64 KiB) once stored cannot be kept, so such a call
  is rolled back with `:quota_exceeded`.

  The keys live in a table named `marionettedb_retry_keys`. Tenant SQL may not
  name it, `describe/2` and exports leave it out, and it does not count towards
  the table limit (it does count towards size). If it is dropped it is created
  again on the next keyed write, and the keys it held are forgotten.
  A retry key needs the default `access: :write`.
  """
  @spec transaction(db(), Context.t(), [{String.t(), [term()]}], keyword()) ::
          {:ok, [Result.t()]} | {:error, Error.t()}
  def transaction(%Handle{} = db, %Context{} = context, statements, opts \\ []) when is_list(statements) do
    instance = Instance.fetch!(context.instance)
    policy = instance.policy

    with {:ok, access, retry_key} <- request_options(opts),
         :ok <- check_count(statements, policy),
         {:ok, kinds} <- filter_all(statements, policy) do
      kind = if Enum.all?(kinds, &(&1 == :read)), do: :read, else: :write

      execute(instance, db, context, %{
        mode: :transaction,
        statements: statements,
        kind: kind,
        limits: limits(policy, opts, policy.transaction_timeout_ms, access),
        retry_key: retry_key
      })
    end
  end

  @doc "Returns the database's tables with their columns and indexes, and the SQL dialect."
  @spec describe(db(), Context.t()) :: {:ok, map()} | {:error, Error.t()}
  def describe(%Handle{} = db, %Context{} = context) do
    instance = Instance.fetch!(context.instance)
    policy = instance.policy

    # Built here, not by the caller, so these bypass the filter. Read through
    # the read-only account, which can describe while a write holds the other.
    limits = Schema.limits(limits(policy, [], policy.query_timeout_ms, :read))

    with {:ok, results} <-
           execute(instance, db, context, %{
             mode: :batch,
             statements: Schema.statements("DATABASE()"),
             kind: :read,
             limits: limits,
             retry_key: nil
           }) do
      {:ok, Schema.build(results)}
    end
  end

  @doc """
  Brings the database's schema up to date with a list of migration files, given
  as `{name, sql}` pairs. Files already applied are skipped; the others run in
  order of their names. Either all of them take effect or none.

      files = [
        {"migrations/0001_init.sql", "CREATE TABLE notes (id INT PRIMARY KEY, body TEXT);"},
        {"migrations/0002_index.sql", "CREATE INDEX by_body ON notes (body(20));"}
      ]

      {:ok, %{applied: ["migrations/0001_init.sql", "migrations/0002_index.sql"]}} =
        MarionetteDB.migrate(db, context, files)

      {:ok, %{applied: []}} = MarionetteDB.migrate(db, context, files)

  Always pass every file, not only the new ones. The name and SHA-256 of each
  applied file are recorded inside the database, and the call is refused with
  `:conflict` if an applied file is missing or has changed by even a byte, or if a
  new one sorts before one already applied. Names are compared byte by byte, so
  number them with leading zeros. `error.details` is `%{reason: reason, file: name}`.

  ## How it works

  MariaDB commits at each schema statement, so a failed migration cannot be rolled
  back. Instead the files run on a copy:

    1. New writes to the database are held off, on every gateway node, and those
       running are waited for.
    2. Every table is copied, with its rows, to a scratch database.
    3. The files run there, as a temporary account that can reach nothing else.
    4. One `RENAME TABLE` statement puts the copy in place of the old tables. The
       server does all of it or none of it, also if it crashes meanwhile.

  If anything fails before step 4 the database is as it was. If the answer to
  step 4 is lost, the record of applied files says what happened and the call
  answers accordingly. Only if that cannot be read either is the result
  `:outcome_unknown`; calling again with the same files is then safe.

  ## What others see meanwhile

  Calls on the read-write account, which is the default for reads too, wait up to
  `busy_wait_ms` and then return `:busy`. Calls with `access: :read` see the old
  tables until the swap and the new ones after it; a read transaction that spans
  the swap may get `:conflict`. A second `migrate/4` with something to apply is
  refused with `:conflict` at once, as is one made while another caller holds the
  database's lock (see `with_migration_lock/3`); one with nothing left to apply
  answers as usual. A read or export that runs for long delays
  the swap, and past the time limit makes the call return `:busy`. Suspending,
  deleting or purging the database ends the migration, which then returns
  `:conflict`; once that call has returned, the swap can no longer happen.

  The hold belongs to one session on the server. If this node dies, the server
  ends it and writes go on, with nothing changed.

  ## Before the first migration: upgrade in two steps

  The hold stops only writers that ask for it, as every release from this one on
  does. **A write from an older release is not held back, and can be lost** when
  the tables are swapped. So:

    1. Deploy this release to every node that uses the registry, and make sure none
       of the older ones is still running, including workers and consoles.
    2. Only then let anything call `migrate/4`.

  The same goes for rolling back: stop calling `migrate/4` first. Anything else
  that writes to the tenant databases without this library, such as an operator's
  client or a restore script, must be stopped during a migration. A migration
  that notices such a write gives up with `:conflict`, but it misses many.

  ## Limits

    * Time and space: copying takes time in proportion to the data, writes are
      held for all of it, and the server briefly needs room for a second copy.
      The policy's `migration_timeout_ms` limits the work. A server rollback can
      keep writes waiting longer and checking the outcome can take extra time.
    * Files hold the same SQL as `query/5` accepts, with `;` between statements.
      Not supported: parameters, `START TRANSACTION` and `COMMIT`, `DELIMITER`,
      and views, triggers, procedures, events and sequences.
    * A database in which an operator made a view, sequence or system-versioned
      table is refused with `:unsupported_sql`, as is a table that has rows but only
      generated columns. With a trigger the swap fails and nothing changes.
    * Exports hold the tables and rows but not the record of applied files.

  ## Undoing one

  The tables a migration replaced are not dropped. They are kept for
  `migration_keep_ms` (7 days), out of the tenant's reach, and
  `MarionetteDB.Admin.undo_migration/2` puts them back. Only the last migration's
  are kept: the next one replaces them. See `MarionetteDB.Admin.kept_copy/2`.

  ## Options

    * `:timeout` (milliseconds), which may only tighten `migration_timeout_ms`.
      Finding out what became of an interrupted migration may take some seconds more.
  """
  @spec migrate(db(), Context.t(), [{String.t(), String.t()}], keyword()) ::
          {:ok, %{applied: [String.t()]}} | {:error, Error.t()}
  def migrate(%Handle{} = db, %Context{} = context, files, opts \\ []) do
    instance = Instance.fetch!(context.instance)
    policy = instance.policy

    # Most calls find nothing to do or a file to refuse. Those need no hold.
    with {:ok, files} <- Migrations.parse(files, policy),
         {:ok, applied} <- applied(instance, db, context),
         {:ok, [_ | _] = pending} <- Migrations.pending(Enum.map(applied, &{&1.name, &1.sha256}), files),
         {:ok, record} <- record(instance, db, context, true),
         statements = for(file <- pending, sql <- file.statements, do: {sql, []}),
         {:ok, record} <- quota(instance, record, statements, true),
         limits = limits(policy, opts, policy.migration_timeout_ms, :write),
         expected = Enum.map(pending, & &1.name),
         # Every migration runs under the database's lock, its caller's or one of its own.
         {:ok, result} <-
           Lock.run(instance, record, fn -> Migrator.run(instance, record, files, expected, limits) end),
         {:ok, names} <- result do
      {:ok, %{applied: names}}
    else
      {:ok, []} -> {:ok, %{applied: []}}
      {:error, _} = error -> error
    end
  end

  @doc """
  Runs `fun` while this process holds the database's migration lock, and
  returns `{:ok, value}` with what it returned. At most one caller holds the
  lock at a time, on any gateway node. It is never waited for: if another
  caller holds it, or a migration of the database is running, the answer is
  `:conflict` at once and `fun` is not run.

  `migrate/4` always runs under this lock. Called alone it takes the lock for
  itself, so a migration is refused with `:conflict` while another caller holds
  the lock. Called inside `fun`, by the same process, it runs under the lock
  already held. That is what this function is for: an application that records
  the schema's version somewhere else can check it, migrate, and record the new
  one, with no other caller migrating in between.

      MarionetteDB.with_migration_lock(db, context, fn ->
        with :ok <- MyApp.check_version(site),
             {:ok, _} <- MarionetteDB.migrate(db, context, files),
             do: MyApp.commit_version(site)
      end)

  ## What it is

  A lock on the database server, held by a session of its own (a different lock
  from the write hold, which belongs to the session that makes the swap). It
  ends when `fun` returns or raises, when the calling process dies, and when
  this node or its connection to the server is lost; the server then frees it
  within about 30 seconds at most. The same process may nest calls. Another
  process, such as a task started inside `fun`, does not hold the lock, and a
  `migrate/4` it calls is refused.

  If the lock's session is lost while `fun` runs, `fun` runs on, but a
  migration under it does not swap: the session that would swap looks, as the
  last thing before it does, whether the lock is still held by the session
  that took it, and gives up with `:conflict` otherwise. Should the lock be
  lost in the moment after that look, the swap is made, and nobody else can
  take the lock until that migration's session has ended.

  The lock belongs to a database that exists: it is taken on a handle, and
  there is no lock for a key whose database has not been created. Create the
  database first (`open/3` with `create: true`, which is safe to race) and take
  the lock then. The database must be ready; a suspended one gives `:forbidden`.

  The lock binds callers of this release or later. A node still running 0.3.0
  migrates without it.
  """
  @spec with_migration_lock(db(), Context.t(), (-> value)) :: {:ok, value} | {:error, Error.t()}
        when value: var
  def with_migration_lock(%Handle{} = db, %Context{} = context, fun) when is_function(fun, 0) do
    instance = Instance.fetch!(context.instance)

    # Only reading the record is guarded: what `fun` raises is the caller's.
    found =
      try do
        record(instance, db, context, true)
      rescue
        MarionetteDB.RegistryError -> MarionetteDB.RegistryError.unavailable()
      end

    with {:ok, record} <- found, do: Lock.run(instance, record, fun)
  end

  @doc """
  The migration files applied to the database, in order, each with its `:name`,
  the `:sha256` of its bytes and when it was applied (UTC).
  """
  @spec migrations(db(), Context.t()) ::
          {:ok, [%{name: String.t(), sha256: binary(), applied_at: NaiveDateTime.t()}]} | {:error, Error.t()}
  def migrations(%Handle{} = db, %Context{} = context),
    do: applied(Instance.fetch!(context.instance), db, context)

  # Built here, like describe/2, because tenant SQL may not name the table.
  defp applied(instance, db, context) do
    policy = instance.policy

    limits = %{
      limits(policy, [], policy.query_timeout_ms, :read)
      | max_rows: 10_000,
        max_result_bytes: 16_777_216
    }

    request = %{
      mode: :batch,
      statements: [{"SELECT name, sha256, applied_at FROM #{Migrations.table()} ORDER BY position", []}],
      kind: :read,
      limits: limits,
      retry_key: nil
    }

    case execute(instance, db, context, request) do
      {:ok, [%{rows: rows}]} ->
        {:ok, Enum.map(rows, fn [name, hash, at] -> %{name: name, sha256: hash, applied_at: at} end)}

      # Never migrated.
      {:error, %Error{code: 1146}} ->
        {:ok, []}

      {:error, _} = error ->
        error
    end
  end

  # ---- registry outages ---------------------------------------------------
  # Every public call answers with a tagged tuple even when the registry is down.

  defoverridable open: 3, query: 5, transaction: 4, describe: 2, migrate: 4, migrations: 2

  def open(a0, a1, a2) do
    super(a0, a1, a2)
  rescue
    MarionetteDB.RegistryError -> MarionetteDB.RegistryError.unavailable()
  end

  def query(a0, a1, a2, a3, a4) do
    super(a0, a1, a2, a3, a4)
  rescue
    MarionetteDB.RegistryError -> MarionetteDB.RegistryError.unavailable()
  end

  def transaction(a0, a1, a2, a3) do
    super(a0, a1, a2, a3)
  rescue
    MarionetteDB.RegistryError -> MarionetteDB.RegistryError.unavailable()
  end

  def describe(a0, a1) do
    super(a0, a1)
  rescue
    MarionetteDB.RegistryError -> MarionetteDB.RegistryError.unavailable()
  end

  def migrate(a0, a1, a2, a3) do
    super(a0, a1, a2, a3)
  rescue
    MarionetteDB.RegistryError -> MarionetteDB.RegistryError.unavailable()
  end

  def migrations(a0, a1) do
    super(a0, a1)
  rescue
    MarionetteDB.RegistryError -> MarionetteDB.RegistryError.unavailable()
  end

  # ---- execution ---------------------------------------------------------

  defp execute(instance, db, context, request, repaired? \\ false, fresh? \\ false) do
    started = System.monotonic_time()

    with {:ok, record} <- record(instance, db, context, fresh?) do
      {mode, keyed} = mode(instance, record, request)

      # A retry key already recorded is answered whatever the quota says: the
      # write it names was applied, and a size refusal would read as "not
      # applied". Only a request whose key is not recorded yet is refused.
      {record, mode, kind, refusal} =
        case quota(instance, record, request.statements, true) do
          {:ok, record} -> {record, mode, request.kind, nil}
          {:error, refusal} when keyed != nil -> {record, {:keyed_lookup, keyed}, :read, refusal}
          {:error, refusal} -> {record, nil, nil, refusal}
        end

      case mode && Executor.run(instance, record, mode, request.statements, kind, request.limits) do
        nil ->
          {:error, refusal}

        {:ok, :not_recorded} ->
          {:error, refusal}

        {:login_refused, _code} when not fresh? ->
          # Our cached record may be stale, or the tenant damaged its own account. Re-read and decide.
          execute(instance, db, context, request, repaired?, true)

        {:login_refused, 4151} when not repaired? ->
          # The account is locked though the record says ready: a resume that never
          # reached the host. A tenant cannot lock itself, so nothing needs rebuilding.
          case MarionetteDB.Lifecycle.enforce(instance, record.id) do
            :ok -> execute(instance, db, context, request, true, true)
            {:error, _} -> {:error, Error.new(:unavailable, "the storage host refused the connection", 4151)}
          end

        {:login_refused, _code} when not repaired? ->
          # The registry says ready but the host refuses the login: repair and try once more.
          # This is also how a database made before read-only accounts existed gets one.
          with :ok <- Provisioner.repair(instance, record) do
            execute(instance, db, context, request, true, true)
          end

        {:login_refused, code} ->
          {:error, Error.new(:unavailable, "the storage host refused the connection", code)}

        outcome ->
          outcome =
            case outcome do
              {:replay, hash, stored} -> RetryKey.open(instance, record, keyed, hash, stored)
              other -> other
            end

          AccessTracker.touch(instance, record.id)
          emit(instance, request.mode, request.kind, outcome, started)
          outcome
      end
    end
  end

  # A retry key turns a request into a keyed one, built for this record: the
  # stored result is sealed with its physical name.
  defp mode(_instance, _record, %{retry_key: nil, mode: mode}), do: {mode, nil}

  defp mode(instance, record, %{retry_key: key, mode: mode, statements: statements, kind: kind}) do
    keyed = RetryKey.request(instance, record, key, mode, statements)
    {if(kind == :ddl, do: {:keyed_ddl, keyed}, else: {:keyed, keyed}), keyed}
  end

  defp record(instance, %Handle{id: id} = handle, context, fresh?) do
    case Cache.by_id(instance, id, fresh: fresh?) do
      {:ok, %Record{state: state}} when state != :ready and not fresh? ->
        # Before refusing, make sure the refusal is not a stale cache entry: a
        # database resumed on another node should work here straight away.
        record(instance, handle, context, true)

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

  # A database over its soft quota keeps working for reads and for anything
  # that frees space; statements that would grow it are refused until a
  # measurement shows it is back under the limit.
  defp quota(%{policy: %{quota_action: :restrict} = policy} = instance, record, statements, remeasure?) do
    over = Stats.over(policy, record)

    blocked? =
      over != [] and
        Enum.any?(statements, fn {sql, _} ->
          case Filter.growth(sql) do
            :none -> false
            :new_table -> true
            # Rebuilding a table is how allocated space is given back.
            :alter -> :size in over
            _ -> :size in over or :allocated in over
          end
        end)

    cond do
      not blocked? ->
        {:ok, record}

      remeasure? and stale?(record.stats_at) ->
        # The stored measurement may predate a clean-up. Look again before refusing.
        _ = Stats.measure(instance, [record])

        case Cache.by_id(instance, record.id, fresh: true) do
          {:ok, fresh} -> quota(instance, fresh, statements, false)
          :error -> {:error, Error.new(:not_found, "no such database")}
        end

      true ->
        {:error, Error.new(:quota_exceeded, quota_message(policy, record, over))}
    end
  end

  defp quota(_instance, record, _statements, _remeasure?), do: {:ok, record}

  defp stale?(nil), do: true
  defp stale?(at), do: DateTime.diff(DateTime.utc_now(), at, :millisecond) > 2_000

  defp quota_message(policy, record, over) do
    policy = Policy.for_database(policy, record)

    what =
      Enum.map_join(over, " and ", fn
        :size ->
          "its size limit (about #{Float.round(record.size_bytes / 1_048_576, 1)} MiB used of " <>
            "#{Float.round(policy.max_database_bytes / 1_048_576, 1)} MiB)"

        :allocated ->
          "its file space limit (about #{Float.round(record.allocated_bytes / 1_048_576, 1)} MiB held of " <>
            "#{Float.round(Stats.allocated_limit(policy) / 1_048_576, 1)} MiB)"

        :tables ->
          "its table limit (#{record.table_count} of #{policy.max_tables})"
      end)

    fix =
      cond do
        :size in over ->
          "Delete rows or drop tables, then retry; freed space can take a few seconds to register."

        :allocated in over ->
          "Deleting rows does not shrink files: run TRUNCATE TABLE or DROP TABLE, or rebuild a table " <>
            "with ALTER TABLE <name> FORCE, then retry."

        true ->
          "Drop a table, then retry."
      end

    "this database is over #{what}. Reads, DELETE, TRUNCATE and DROP still work. " <> fix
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
      [:marionettedb, :execute, :stop],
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

  @doc false
  def check_params(params, policy) do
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

  defp request_options(opts) do
    access = Keyword.get(opts, :access, :write)
    retry_key = Keyword.get(opts, :retry_key)

    cond do
      access not in [:read, :write] ->
        {:error, Error.new(:invalid_sql, "access must be :read or :write")}

      retry_key != nil and access == :read ->
        {:error,
         Error.new(:invalid_sql, "a retry key needs write access; the read-only account cannot store it")}

      true ->
        with :ok <- RetryKey.check(retry_key), do: {:ok, access, retry_key}
    end
  end

  # The account to use travels with the limits to the executor.
  defp limits(policy, opts, default_timeout, access) do
    %{
      access: access,
      timeout_ms: tighten(opts[:timeout], default_timeout),
      max_rows: tighten(opts[:max_rows], policy.max_rows),
      max_result_bytes: policy.max_result_bytes,
      cancel_grace_ms: policy.cancel_grace_ms
    }
  end

  defp tighten(requested, limit) when is_integer(requested) and requested > 0, do: min(requested, limit)
  defp tighten(_, limit), do: limit
end
