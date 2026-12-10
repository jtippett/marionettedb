defmodule MarionetteDB.Stats do
  @moduledoc false
  # Approximate size and table count per database, measured a bounded batch at
  # a time. Measuring every database in one query took 109 seconds at 50,000
  # databases, so this never does that.

  alias MarionetteDB.{Audit, Instance, Lifecycle}
  alias MarionetteDB.Registry.Record

  @doc "Measures the databases most in need of it. Returns how many were measured."
  @spec collect(Instance.t()) :: non_neg_integer()
  def collect(%Instance{} = instance) do
    records =
      instance
      |> Instance.registry(:stats_candidates, [instance.policy.stats_batch])
      |> Enum.filter(&(&1.host_id == instance.host.id))

    case measure(instance, records) do
      {:ok, measured} -> length(measured)
      {:error, _} -> 0
    end
  end

  @doc "Measures the given records now, stores the results and applies the quota policy."
  @spec measure(Instance.t(), [Record.t()]) :: {:ok, [map()]} | {:error, term()}
  def measure(_instance, []), do: {:ok, []}

  def measure(%Instance{} = instance, records) do
    with {:ok, by_name} <- instance.adapter.stats(instance.host, Enum.map(records, & &1.physical_name)) do
      now = DateTime.utc_now()

      {:ok,
       Enum.map(records, fn record ->
         stats = by_name |> Map.fetch!(record.physical_name) |> Map.put(:stats_at, now)
         :ok = Instance.registry(instance, :put_stats, [record.id, stats])
         check_quota(instance, record, stats)
         stats
       end)}
    end
  end

  @doc """
  Which soft limits a measurement exceeds. A record's own limits, when it has
  them, take the place of the policy's.
  """
  def over(policy, %{table_count: tables, size_bytes: bytes} = stats) do
    policy = MarionetteDB.Policy.for_database(policy, stats)
    allocated = Map.get(stats, :allocated_bytes)
    allocated_limit = allocated_limit(policy)

    Enum.filter([:size, :allocated, :tables], fn
      :size -> is_integer(bytes) and policy.max_database_bytes != nil and bytes > policy.max_database_bytes
      :allocated -> is_integer(allocated) and allocated_limit != nil and allocated > allocated_limit
      :tables -> is_integer(tables) and policy.max_tables != nil and tables > policy.max_tables
    end)
  end

  @doc "The limit on allocated file space, or nil for none."
  def allocated_limit(%{max_allocated_bytes: limit}) when is_integer(limit), do: limit
  def allocated_limit(%{max_database_bytes: size}) when is_integer(size), do: 3 * size
  def allocated_limit(_), do: nil

  defp check_quota(instance, record, stats) do
    case over(instance.policy, Map.merge(record, stats)) do
      [] ->
        :ok

      exceeded ->
        :telemetry.execute(
          [:marionettedb, :quota, :exceeded],
          %{
            size_bytes: stats.size_bytes,
            allocated_bytes: stats.allocated_bytes,
            table_count: stats.table_count
          },
          %{instance: instance.name, exceeded: exceeded}
        )

        # With :restrict nothing is done here: the gateway reads the stored
        # measurement and refuses statements that would grow the database.
        if instance.policy.quota_action == :suspend and record.state == :ready do
          reason = "suspended: over the #{Enum.join(exceeded, " and ")} limit"
          result = Lifecycle.suspend(instance, record.id, reason)

          _ =
            Audit.note(
              instance,
              :quota_suspend,
              [record.id],
              if(match?({:ok, _}, result), do: :ok, else: :unavailable)
            )
        end

        :ok
    end
  end
end
