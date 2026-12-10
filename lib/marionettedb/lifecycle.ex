defmodule MarionetteDB.Lifecycle do
  @moduledoc false
  # State changes after creation. Each is a compare-and-set on the registry
  # record followed (or preceded) by an idempotent change on the storage host,
  # so a crash at any point leaves something the reconciler can finish.
  #
  # Suspension is enforced by the host: locking the account refuses new logins
  # and killing its sessions ends work in flight. Every gateway node is
  # therefore affected at once, with no coordination between them.

  alias MarionetteDB.{Audit, Cache, Error, Instance}
  alias MarionetteDB.Registry.Record

  @cas_attempts 4

  @spec suspend(Instance.t(), String.t(), String.t() | nil) :: {:ok, Record.t()} | {:error, Error.t()}
  def suspend(%Instance{} = instance, id, reason \\ nil) do
    with {:ok, record} <-
           cas(instance, id, fn
             %Record{state: :ready} -> {:update, %{state: :suspended, last_error: reason}}
             %Record{state: :suspended} -> :keep
             record -> wrong_state(record)
           end),
         :ok <- recorded(enforce(instance, id)) do
      {:ok, record}
    end
  end

  @spec resume(Instance.t(), String.t()) :: {:ok, Record.t()} | {:error, Error.t()}
  def resume(%Instance{} = instance, id) do
    # The record changes first. Unlocking first could leave the account of a
    # database that is meanwhile being deleted open on the host.
    with {:ok, record} <-
           cas(instance, id, fn
             %Record{state: :suspended} -> {:update, %{state: :ready, last_error: nil}}
             %Record{state: :ready} -> :keep
             record -> wrong_state(record)
           end),
         :ok <- recorded(enforce(instance, id)) do
      {:ok, record}
    end
  end

  @doc """
  Makes the account on the host match the record as it is now: unlocked if
  ready, locked if suspended or awaiting deletion, gone if purging or purged. The record is
  read again afterwards, and the step repeated if someone changed it meanwhile,
  so two operations racing each other cannot leave the host on the loser's side.
  """
  @spec enforce(Instance.t(), String.t()) :: :ok | {:error, term()}
  def enforce(%Instance{} = instance, id, attempts \\ 3) do
    with {:ok, record} <- Instance.registry(instance, :fetch_by_id, [id]) do
      %{adapter: adapter, host: host} = instance

      result =
        case record.state do
          :ready -> adapter.unlock(host, record.physical_name)
          state when state in [:suspended, :pending_deletion] -> adapter.lock(host, record.physical_name)
          # A purge under way has already dropped, or is about to. Dropping again
          # undoes a repair that recreated the objects in between.
          state when state in [:purging, :deleted] -> adapter.drop(host, record.physical_name)
          # Creation has its own worker.
          _ -> :ok
        end

      case Instance.registry(instance, :fetch_by_id, [id]) do
        {:ok, %Record{generation: generation}} when generation == record.generation -> result
        _ when attempts > 1 -> enforce(instance, id, attempts - 1)
        _ -> result
      end
    else
      :error -> :ok
    end
  end

  @doc """
  Marks the database deleted and locks it. Its data stays on the host until
  `purge_after`, during which `restore/2` brings it back. With a retention of
  zero it is purged immediately.
  """
  @spec delete(Instance.t(), String.t(), non_neg_integer()) :: {:ok, Record.t()} | {:error, Error.t()}
  def delete(%Instance{} = instance, id, retention_ms) when is_integer(retention_ms) and retention_ms >= 0 do
    purge_after = DateTime.add(DateTime.utc_now(), retention_ms, :millisecond)

    with {:ok, record} <-
           cas(instance, id, fn
             %Record{state: state} when state in [:ready, :suspended] ->
               {:update, %{state: :pending_deletion, purge_after: purge_after}}

             %Record{state: :pending_deletion} ->
               :keep

             record ->
               wrong_state(record)
           end),
         :ok <- recorded(enforce(instance, id)) do
      if retention_ms == 0, do: purge(instance, record), else: {:ok, record}
    end
  end

  @spec restore(Instance.t(), String.t()) :: {:ok, Record.t()} | {:error, Error.t()}
  def restore(%Instance{} = instance, id) do
    with {:ok, record} <-
           cas(instance, id, fn
             %Record{state: :pending_deletion} -> {:update, %{state: :suspended, purge_after: nil}}
             record -> wrong_state(record)
           end) do
      # The account should already be locked. If the delete never reached the
      # host it is not; the reconciler locks it should this attempt fail too.
      _ = enforce(instance, id)
      {:ok, record}
    end
  end

  @doc "Drops the database and account of a record that is pending deletion or already purging."
  @spec purge(Instance.t(), Record.t()) :: {:ok, Record.t()} | {:error, Error.t()}
  def purge(%Instance{} = instance, %Record{id: id}) do
    with {:ok, record} <-
           cas(instance, id, fn
             %Record{state: :pending_deletion} -> {:update, %{state: :purging}}
             %Record{state: :purging} -> :keep
             record -> wrong_state(record)
           end) do
      result =
        with :ok <- host(instance.adapter.drop(instance.host, record.physical_name)),
             {:ok, %{database: false, account: false, read_account: false}} <-
               instance.adapter.exists(instance.host, record.physical_name) do
          cas(instance, id, fn
            %Record{state: :purging} -> {:update, %{state: :deleted, purge_after: nil, last_error: nil}}
            record -> wrong_state(record)
          end)
        else
          {:error, %Error{} = error} -> {:error, error}
          _ -> {:error, Error.new(:unavailable, "the database could not be removed from the storage host")}
        end

      outcome = if match?({:ok, _}, result), do: :ok, else: :unavailable
      _ = Audit.note(instance, :purge, [id], outcome)
      :telemetry.execute([:marionettedb, :purge], %{count: 1}, %{instance: instance.name, result: outcome})

      if outcome != :ok do
        _ =
          Instance.registry(instance, :update, [
            id,
            record.generation,
            %{last_error: "purge failed; it will be retried"}
          ])
      end

      result
    end
  end

  @doc """
  Changes a database's own limits (`nil` restores the instance default) and
  applies its connection limit to the host. If the host cannot be reached the
  change stays recorded; the reconciler applies it later.
  """
  @spec set_limits(Instance.t(), String.t(), map()) :: {:ok, Record.t()} | {:error, Error.t()}
  def set_limits(%Instance{} = instance, id, limits) when is_map(limits) do
    with {:ok, record} <-
           cas(instance, id, fn
             %Record{state: state} when state in [:ready, :suspended, :pending_deletion] ->
               {:update, limits}

             record ->
               wrong_state(record)
           end),
         :ok <-
           recorded(
             instance.adapter.set_connections(
               instance.host,
               record.physical_name,
               Instance.account_options(instance, record)
             )
           ) do
      {:ok, record}
    end
  end

  @doc "Purges every record whose retention has run out. Returns how many were purged."
  @spec purge_due(Instance.t()) :: non_neg_integer()
  def purge_due(%Instance{} = instance), do: purge_due(instance, nil, 0)

  defp purge_due(instance, cursor, count) do
    {records, next} =
      Instance.registry(instance, :list, [
        [state: :pending_deletion, purge_due: DateTime.utc_now(), host_id: instance.host.id, after: cursor]
      ])

    count = count + Enum.count(records, &match?({:ok, _}, purge(instance, &1)))
    if next, do: purge_due(instance, next, count), else: count
  end

  # ---- helpers -----------------------------------------------------------

  @doc false
  def fetch(instance, id) do
    case Instance.registry(instance, :fetch_by_id, [id]) do
      {:ok, %Record{host_id: host_id} = record} when host_id == instance.host.id -> {:ok, record}
      _ -> {:error, Error.new(:not_found, "no such database")}
    end
  end

  defp cas(instance, id, decide, attempts \\ @cas_attempts) do
    with {:ok, record} <- fetch(instance, id) do
      case decide.(record) do
        :keep ->
          {:ok, Cache.put(instance, record)}

        {:update, changes} ->
          case Instance.registry(instance, :update, [id, record.generation, changes]) do
            {:ok, updated} ->
              {:ok, Cache.put(instance, updated)}

            {:error, :stale} when attempts > 1 ->
              cas(instance, id, decide, attempts - 1)

            {:error, :stale} ->
              {:error, Error.new(:conflict, "the database is being changed by another operation; try again")}
          end

        {:error, %Error{}} = error ->
          error
      end
    end
  end

  defp recorded(:ok), do: :ok

  # The registry already holds the change. The reconciler brings the host in line when it is back.
  defp recorded({:error, _}),
    do:
      {:error,
       Error.new(
         :unavailable,
         "the change is recorded, but the storage host could not be reached to apply it"
       )}

  defp host(:ok), do: :ok
  defp host({:error, _}), do: {:error, Error.new(:unavailable, "the storage host could not be reached")}

  defp wrong_state(%Record{state: :deleted}), do: {:error, Error.new(:not_found, "no such database")}

  defp wrong_state(%Record{state: state}),
    do: {:error, Error.new(:conflict, "the database is #{String.replace(Atom.to_string(state), "_", " ")}")}
end
