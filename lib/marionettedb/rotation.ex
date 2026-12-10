defmodule MarionetteDB.Rotation do
  @moduledoc false
  # Replaces a database's passwords, both accounts' at once. The record changes first (a higher
  # credential version, made with the current master key), then the account on
  # the host. If the host step fails, the next request finds its login refused,
  # reads the record again and repairs the account, so the two cannot stay apart.

  alias MarionetteDB.{Cache, Error, Instance, Lifecycle}
  alias MarionetteDB.Registry.Record

  @rotatable [:ready, :suspended, :pending_deletion]

  @spec rotate(Instance.t(), String.t()) :: {:ok, Record.t()} | {:error, Error.t()}
  def rotate(%Instance{} = instance, id), do: rotate(instance, id, 4)

  defp rotate(instance, id, attempts) do
    with {:ok, record} <- Lifecycle.fetch(instance, id),
         :ok <- rotatable(record) do
      changes = %{credential_version: record.credential_version + 1, key_id: instance.key_id}

      case Instance.registry(instance, :update, [id, record.generation, changes]) do
        {:ok, updated} ->
          Cache.put(instance, updated)
          result = apply_to_host(instance, updated, 3)

          :telemetry.execute([:marionettedb, :rotate], %{count: 1}, %{
            instance: instance.name,
            result: if(match?({:ok, _}, result), do: :ok, else: :unavailable)
          })

          result

        {:error, :stale} when attempts > 1 ->
          rotate(instance, id, attempts - 1)

        {:error, :stale} ->
          {:error, Error.new(:conflict, "the database is being changed by another operation; try again")}
      end
    end
  end

  @doc """
  Rotates databases whose password was made with a master key other than the
  current one, up to `limit` of them. Returns how many were rotated, how many
  failed, and whether more remain. Progress lives in the registry, so this can
  be stopped and called again.
  """
  @spec rotate_outdated(Instance.t(), pos_integer()) ::
          %{rotated: non_neg_integer(), failed: non_neg_integer(), remaining: boolean()}
  def rotate_outdated(%Instance{} = instance, limit) when is_integer(limit) and limit > 0,
    do: outdated(instance, nil, limit, %{rotated: 0, failed: 0, remaining: false})

  defp outdated(_instance, _cursor, 0, acc), do: %{acc | remaining: true}

  defp outdated(instance, cursor, left, acc) do
    {records, next} =
      Instance.registry(instance, :list, [
        [
          state: @rotatable,
          host_id: instance.host.id,
          key_id_not: instance.key_id,
          limit: min(left, 100),
          after: cursor
        ]
      ])

    acc =
      Enum.reduce(records, acc, fn record, acc ->
        case rotate(instance, record.id) do
          {:ok, _} -> %{acc | rotated: acc.rotated + 1}
          {:error, _} -> %{acc | failed: acc.failed + 1}
        end
      end)

    cond do
      next == nil -> %{acc | remaining: acc.failed > 0}
      true -> outdated(instance, next, left - length(records), acc)
    end
  end

  # Sets the password the record now calls for. If the record moved on while
  # that happened (a second rotation), sets it again from the newer record, so
  # two rotations racing cannot leave the host on the older password.
  defp apply_to_host(instance, record, attempts) do
    result =
      with {:ok, secrets} <- Instance.secrets(instance, record) do
        instance.adapter.set_password(instance.host, record.physical_name, secrets)
      end

    case Instance.registry(instance, :fetch_by_id, [record.id]) do
      {:ok, %Record{credential_version: version, key_id: key_id}}
      when version == record.credential_version and key_id == record.key_id ->
        finish(result, record)

      {:ok, %Record{state: state} = newer} when state in @rotatable and attempts > 1 ->
        apply_to_host(instance, newer, attempts - 1)

      _ ->
        finish(result, record)
    end
  end

  defp finish(:ok, record), do: {:ok, record}

  defp finish({:error, _}, _record),
    do:
      {:error,
       Error.new(
         :unavailable,
         "the new credentials are recorded, but the storage host could not be reached to apply them; " <>
           "the old password works until the database is next used or this is run again"
       )}

  defp rotatable(%Record{state: state}) when state in @rotatable, do: :ok
  defp rotatable(%Record{state: :deleted}), do: {:error, Error.new(:not_found, "no such database")}

  defp rotatable(%Record{state: state}),
    do: {:error, Error.new(:conflict, "the database is #{String.replace(Atom.to_string(state), "_", " ")}")}
end
