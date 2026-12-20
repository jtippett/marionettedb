defmodule MarionetteDB.Export do
  @moduledoc """
  Writes one database to a destination as a logical SQL dump.

  The export is synchronous and reads one consistent snapshot, so the dump is a
  single point in time while the database stays in use. Nothing is suspended,
  so an export cannot undo an operator's suspension, and several can run at
  once. If the tenant creates, drops, renames or alters a table during the
  export, or a migration swaps in new tables, the export fails with
  `:conflict` and can simply be run again. The result reports
  `:max_statement_bytes`, the size of the largest statement in the dump, which
  is what `max_allowed_packet` must allow when loading it.

  Destinations are named in the instance configuration and chosen by name, so a
  caller never supplies a path:

      export_destinations: %{local: {MarionetteDB.Export.File, dir: "/var/lib/marionettedb/exports"}}

  A destination module implements this behaviour.
  """

  alias MarionetteDB.{Error, Executor, Instance, Lifecycle}
  alias MarionetteDB.Registry.Record

  @callback open(opts :: term(), filename :: String.t()) :: {:ok, state :: term()} | {:error, term()}
  @callback write(state :: term(), iodata()) :: :ok | {:error, term()}
  @doc "Makes the export visible and returns where it is."
  @callback commit(state :: term()) :: {:ok, location :: String.t()} | {:error, term()}
  @doc "Discards a partial export."
  @callback abort(state :: term()) :: :ok

  @doc false
  @spec run(Instance.t(), String.t(), term()) :: {:ok, map()} | {:error, Error.t()}
  def run(%Instance{} = instance, id, destination) do
    with {:ok, {module, opts}} <- destination(instance, destination),
         :ok <- reader(instance),
         {:ok, %Record{} = record} <- Lifecycle.fetch(instance, id),
         :ok <- exportable(record) do
      write(instance, record, module, opts)
    end
  end

  defp write(instance, record, module, opts) do
    stamp = DateTime.utc_now() |> Calendar.strftime("%Y%m%dT%H%M%SZ")
    unique = Base.encode16(:crypto.strong_rand_bytes(3), case: :lower)

    case module.open(opts, "#{record.id}-#{stamp}-#{unique}.sql") do
      {:ok, sink} ->
        limits = %{
          timeout_ms: instance.policy.export_timeout_ms,
          cancel_grace_ms: instance.policy.cancel_grace_ms
        }

        result =
          Executor.run_service(instance, limits, fn on_connected ->
            instance.adapter.export(
              instance.host,
              record.physical_name,
              &module.write(sink, &1),
              on_connected
            )
          end)

        with {:ok, counts} <- result,
             {:ok, location} <- module.commit(sink) do
          {:ok, Map.put(counts, :location, location)}
        else
          {:error, %Error{} = error} ->
            module.abort(sink)
            {:error, error}

          {:error, _} ->
            module.abort(sink)
            {:error, Error.new(:unavailable, "the export destination failed")}
        end

      {:error, _} ->
        {:error, Error.new(:unavailable, "the export destination could not be opened")}
    end
  end

  defp destination(instance, name) do
    case Map.fetch(instance.export_destinations, name) do
      {:ok, {module, opts}} -> {:ok, {module, opts}}
      :error -> {:error, Error.new(:not_found, "no export destination named #{inspect(name)} is configured")}
    end
  end

  defp reader(%Instance{host: %{reader: nil}}),
    do: {:error, Error.new(:unavailable, "no reader account is configured for the storage host")}

  defp reader(_), do: :ok

  defp exportable(%Record{state: state}) when state in [:ready, :suspended], do: :ok
  defp exportable(%Record{state: :deleted}), do: {:error, Error.new(:not_found, "no such database")}

  defp exportable(%Record{}),
    do: {:error, Error.new(:conflict, "the database is not in a state that can be exported")}
end
