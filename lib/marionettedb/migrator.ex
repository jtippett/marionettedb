defmodule MarionetteDB.Migrator do
  @moduledoc false
  # Runs one migration and says honestly how it ended.
  #
  # The adapter does the work in a supervised task. Its only step that touches the
  # live database is the last one, a single statement, so every failure before it
  # means "nothing changed". When the answer to that statement is lost, or the task
  # dies, the record inside the database settles it: it was written into the copy,
  # so it is there if and only if the copy was swapped in.
  #
  # A suspension or deletion ends a migration under way by ending its session,
  # which reaches here as a lost connection and is settled the same way.

  alias MarionetteDB.{Admission, Error, Executor, Instance, Lock, Migrations, Policy}
  alias MarionetteDB.Registry.Record

  # On top of the migration's own limit, so that it normally stops by itself.
  @margin_ms 3_000
  # How long settling waits for the migration lock. It is given the margin as well.
  @settle_ms 10_000

  @spec run(Instance.t(), Record.t(), [Migrations.file()], [String.t()], map()) ::
          {:ok, [String.t()]} | {:error, Error.t()}
  def run(%Instance{} = instance, record, files, expected, limits) do
    started = System.monotonic_time()
    name = record.physical_name
    policy = Policy.for_database(instance.policy, record)

    options = %{
      deadline: System.monotonic_time(:millisecond) + limits.timeout_ms,
      max_tables: if(policy.quota_action == :restrict, do: policy.max_tables),
      limits: limits,
      keep_ms: policy.migration_keep_ms,
      # The caller's lock, when this process holds it: checked again just before the swap.
      lock: Lock.held(record.id)
    }

    outcome =
      Executor.run_change(instance, %{limits | timeout_ms: limits.timeout_ms + @margin_ms}, fn on_connected ->
        case Admission.acquire(instance.admission) do
          :ok ->
            try do
              instance.adapter.migrate(
                instance.host,
                name,
                &Migrations.pending(&1, files),
                fn -> ready(instance, record.id, [:ready]) end,
                options,
                on_connected
              )
            after
              Admission.release(instance.admission)
            end

          :full ->
            {:error, %{error: :held, phase: :prepare}}
        end
      end)

    {result, held_ms} =
      case outcome do
        {:ok, applied, %{held_ms: held_ms}} -> {{:ok, applied}, held_ms}
        {:error, failure} -> {failed(instance, record, files, expected, failure, limits), nil}
        {:deadline, _} -> {settle(instance, record, files, expected, limits, unknown(), timeout()), nil}
        :crashed -> {settle(instance, record, files, expected, limits, unknown(), crashed()), nil}
      end

    :telemetry.execute(
      [:marionettedb, :migrate, :stop],
      Map.reject(
        %{duration: System.monotonic_time() - started, held_ms: held_ms},
        fn {_, value} -> value == nil end
      ),
      %{
        instance: instance.name,
        database_id: record.id,
        result: if(match?({:ok, _}, result), do: :ok, else: elem(result, 1).category)
      }
    )

    result
  end

  @doc """
  Puts the database's kept copy back in place of its tables, and keeps those as
  the new kept copy. Returns the names of the migration files applied in the
  tables now live. The caller holds the database's lock.
  """
  @spec undo(Instance.t(), Record.t(), map()) :: {:ok, [String.t()]} | {:error, Error.t()}
  def undo(%Instance{} = instance, record, limits) do
    name = record.physical_name
    # Chosen here, so that a lost answer can be settled by looking for it.
    suffix = Base.encode16(:crypto.strong_rand_bytes(4), case: :lower)

    options = %{
      deadline: System.monotonic_time(:millisecond) + limits.timeout_ms,
      keep_ms: instance.policy.migration_keep_ms,
      lock: Lock.held(record.id),
      suffix: suffix
    }

    outcome =
      Executor.run_change(instance, %{limits | timeout_ms: limits.timeout_ms + @margin_ms}, fn on_connected ->
        instance.adapter.undo_migration(
          instance.host,
          name,
          # A suspended database may be put back too; one being deleted may not.
          fn -> ready(instance, record.id, [:ready, :suspended]) end,
          options,
          on_connected
        )
      end)

    case outcome do
      {:ok, applied} ->
        {:ok, applied}

      {:error, %{phase: phase, error: error} = failure} ->
        if phase == :swap or lost?(error),
          do: settle_undo(instance, record, suffix, limits, describe(failure, instance, record)),
          else: {:error, describe(failure, instance, record)}

      {:deadline, _} ->
        settle_undo(instance, record, suffix, limits, timeout())

      :crashed ->
        settle_undo(instance, record, suffix, limits, crashed())
    end
  end

  # The exchange was made if and only if the kept copy is now the one this call
  # named. Should it be neither that one nor absent in a way that says so, the
  # outcome is not known.
  defp settle_undo(instance, record, suffix, limits, not_applied) do
    limits = %{limits | timeout_ms: @settle_ms + @margin_ms}
    name = record.physical_name

    with {:ok, applied} <-
           Executor.run_change(
             instance,
             limits,
             &instance.adapter.settle_migration(instance.host, name, @settle_ms, &1)
           ),
         {:ok, kept} <- instance.adapter.kept_copy(instance.host, name) do
      if kept != nil and String.ends_with?(kept.database, suffix <> "k"),
        do: {:ok, Enum.map(applied, &elem(&1, 0))},
        else: {:error, stopped(instance, record, [:ready, :suspended], not_applied)}
    else
      _ -> {:error, unknown()}
    end
  end

  # Asked just before the swap: a database suspended, deleted or purged meanwhile is left alone.
  defp ready(instance, id, states) do
    with {:ok, %Record{state: state}} <- Instance.registry(instance, :fetch_by_id, [id]),
         true <- state in states do
      :ok
    else
      _ ->
        {:error,
         Error.new(
           :conflict,
           "the database was suspended or deleted while the migration ran; nothing was changed"
         )}
    end
  rescue
    MarionetteDB.RegistryError ->
      {:error, Error.new(:unavailable, "the registry could not be reached; nothing was changed")}
  end

  # ---- settling ----------------------------------------------------------

  defp failed(instance, record, files, expected, %{phase: :swap} = failure, limits) do
    settle(instance, record, files, expected, limits, unknown(), describe(failure, instance, record))
  end

  defp failed(instance, record, files, expected, failure, limits) do
    error = describe(failure, instance, record)

    # A lost connection leaves the copies behind; settling also clears them away.
    if lost?(failure.error),
      do: settle(instance, record, files, expected, limits, error, error),
      else: {:error, error}
  end

  defp lost?({:network, _}), do: true
  defp lost?({:engine, 1927, _}), do: true
  defp lost?(_), do: false

  # Once the migration lock is ours the old session is gone, so what the record
  # says now is final. `unsettled` is the answer if it cannot be read in time:
  # a session that goes silent is ended, and the lock it holds with it.
  defp settle(instance, record, files, expected, limits, unsettled, not_applied) do
    limits = %{limits | timeout_ms: @settle_ms + @margin_ms}

    case Executor.run_change(
           instance,
           limits,
           &instance.adapter.settle_migration(instance.host, record.physical_name, @settle_ms, &1)
         ) do
      {:ok, applied} ->
        # Another publisher may have appended more files before we got the
        # lock back. Only the names and hashes from this request matter here.
        hashes = Map.new(applied)

        if Enum.all?(files, fn file -> hashes[file.name] == file.hash end),
          do: {:ok, expected},
          else: {:error, stopped(instance, record, [:ready], not_applied)}

      _ ->
        {:error, unsettled}
    end
  end

  # Not applied. If the database was suspended or deleted meanwhile, that is what ended it.
  defp stopped(instance, record, states, error) do
    case ready(instance, record.id, states) do
      {:error, %Error{category: :conflict} = conflict} -> conflict
      _ -> error
    end
  end

  defp unknown do
    Error.new(
      :outcome_unknown,
      "the connection to the storage host was lost, so the change may or may not have been made; " <>
        "a migration can be run again with the same files, nothing is applied twice"
    )
  end

  defp timeout, do: Error.new(:timeout, "the migration exceeded its time limit; nothing was changed")
  defp crashed, do: Error.new(:internal_error, "the migration failed unexpectedly; nothing was changed")

  # ---- describing --------------------------------------------------------

  defp describe(%{error: %Error{} = error}, _instance, _record), do: error

  defp describe(%{error: :held}, _instance, _record) do
    Error.new(
      :busy,
      "the database is busy with another migration or with writes that did not end in time; " <>
        "nothing was changed, try again shortly"
    )
  end

  defp describe(%{error: :readers}, _instance, _record) do
    Error.new(
      :busy,
      "a long read or an export kept the database's tables in use; nothing was changed, try again shortly"
    )
  end

  defp describe(%{error: :out_of_time}, _instance, _record), do: timeout()

  defp describe(%{error: :lock_lost}, _instance, _record) do
    Error.new(
      :conflict,
      "the migration lock this call ran under was lost, so another caller may have the database; " <>
        "nothing was changed"
    )
  end

  defp describe(%{error: :nothing_kept}, _instance, _record),
    do: Error.new(:not_found, "the database has no kept copy to put back; nothing was changed")

  defp describe(%{error: {:disturbed, table}}, _instance, _record) do
    Error.new(
      :conflict,
      "#{table} was changed during the migration by something that does not wait for migrations, " <>
        "so the migration was abandoned; nothing was lost. Find that writer before trying again: " <>
        "it may be a server running an older release"
    )
  end

  defp describe(%{error: {:uncopyable, table, why}}, _instance, _record),
    do:
      Error.new(
        :unsupported_sql,
        "#{table} cannot be carried through a migration: #{why}; nothing was changed"
      )

  defp describe(%{error: {:too_many_tables, count, max}}, _instance, _record) do
    Error.new(
      :quota_exceeded,
      "the migration would leave #{count} tables, more than the limit of #{max}; nothing was changed"
    )
  end

  defp describe(%{error: error, phase: {:file, file, n}}, instance, record) do
    {category, text, code} =
      case error do
        {:engine, 1927, _} -> {:unavailable, "the connection was lost", nil}
        {:engine, code, message} -> {Executor.category(code, message), clean(message, instance, record), code}
        {:network, _} -> {:unavailable, "the connection was lost", nil}
        :undecodable -> {:invalid_sql, "its result holds a value that cannot be read", nil}
        _ -> {:internal_error, "unexpected failure", nil}
      end

    %{
      Error.new(category, "#{file}, statement #{n} failed: #{text}. Nothing was changed.", code)
      | details: %{reason: :failed, file: file}
    }
  end

  defp describe(%{error: {:engine, code, _}}, _instance, _record) when code in [1317, 1969], do: timeout()

  defp describe(%{error: {:engine, code, message}}, instance, record) do
    Error.new(
      :unavailable,
      "the storage host could not carry out the migration: #{clean(message, instance, record)}; nothing was changed",
      code
    )
  end

  defp describe(_failure, _instance, _record),
    do:
      Error.new(
        :unavailable,
        "the storage host could not be reached, or the connection was lost; nothing was changed"
      )

  # Messages may name the copy as well as the database itself.
  defp clean(message, instance, record) do
    ~r/#{instance.host.name_prefix}--[0-9a-f]{24}[cok]/
    |> Regex.scan(message)
    |> List.flatten()
    |> Enum.uniq()
    |> Enum.reduce(message, &Executor.sanitize(&2, &1))
    |> Executor.sanitize(record.physical_name)
  end
end
