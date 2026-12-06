defmodule MarionetteDB.Audit do
  @moduledoc """
  The audit log of privileged actions: every admin read of tenant content and
  every lifecycle operation.

  Each action writes two entries that share a `request_id`: one with outcome
  `:attempt` before anything happens, and one with the result. If the first
  cannot be written the action is refused, so nothing privileged happens
  unrecorded.

  An entry is a map with `:at`, `:request_id`, `:principal`, `:action`,
  `:database_ids`, `:outcome` and `:detail`. Entries never contain SQL
  parameters, results or secrets; admin SQL is identified by a fingerprint.

  Configure a sink as `audit: {module, handle}`. The default,
  `MarionetteDB.Audit.Telemetry`, only emits a telemetry event; use
  `MarionetteDB.Audit.Ecto` or your own module for a durable log.
  """

  alias MarionetteDB.{Error, Instance}

  @type entry :: %{
          at: DateTime.t(),
          request_id: String.t(),
          principal: String.t(),
          action: atom(),
          database_ids: [String.t()],
          outcome: atom(),
          detail: String.t() | nil
        }

  @callback record(handle :: term(), entry()) :: :ok | {:error, term()}

  @doc false
  # Runs `fun` between an attempt entry and a result entry.
  def run(%Instance{} = instance, principal, action, database_ids, detail, fun) do
    base = %{
      request_id: Base.encode16(:crypto.strong_rand_bytes(8), case: :lower),
      principal: principal,
      action: action,
      database_ids: database_ids,
      detail: detail
    }

    case write(instance, Map.put(base, :outcome, :attempt)) do
      :ok ->
        # A registry outage part-way still gets its result entry.
        result =
          try do
            fun.()
          rescue
            MarionetteDB.RegistryError -> MarionetteDB.RegistryError.unavailable()
          end

        outcome =
          case result do
            {:error, %Error{category: category}} -> category
            _ -> :ok
          end

        _ = write(instance, Map.put(base, :outcome, outcome))
        result

      {:error, _} ->
        {:error, Error.new(:unavailable, "the audit log is unavailable, so the action was not performed")}
    end
  end

  @doc false
  # A single entry for work the system does on its own, such as purging.
  def note(%Instance{} = instance, action, database_ids, outcome, detail \\ nil) do
    write(instance, %{
      request_id: Base.encode16(:crypto.strong_rand_bytes(8), case: :lower),
      principal: "system",
      action: action,
      database_ids: database_ids,
      outcome: outcome,
      detail: detail
    })
  end

  defp write(%Instance{audit: {module, handle}} = instance, entry) do
    entry = Map.put(entry, :at, DateTime.utc_now())

    :telemetry.execute([:marionettedb, :audit], %{count: 1}, %{
      instance: instance.name,
      action: entry.action,
      outcome: entry.outcome
    })

    try do
      module.record(handle, entry)
    rescue
      e -> {:error, e}
    catch
      kind, reason -> {:error, {kind, reason}}
    end
  end
end

defmodule MarionetteDB.Audit.Telemetry do
  @moduledoc "The default audit sink. It keeps nothing: entries are visible only as `[:marionettedb, :audit, :entry]` telemetry events."
  @behaviour MarionetteDB.Audit

  @impl true
  def record(_handle, entry) do
    :telemetry.execute([:marionettedb, :audit, :entry], %{count: 1}, entry)
    :ok
  end
end

defmodule MarionetteDB.Audit.Memory do
  @moduledoc "An in-memory audit sink for tests."
  @behaviour MarionetteDB.Audit
  use Agent

  def start_link(opts \\ []), do: Agent.start_link(fn -> [] end, Keyword.take(opts, [:name]))

  @impl true
  def record(agent, entry), do: Agent.update(agent, &[entry | &1])

  @doc "Entries, oldest first."
  def entries(agent), do: agent |> Agent.get(& &1) |> Enum.reverse()
end
