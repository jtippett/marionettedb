defmodule MarionetteDB.AccessTracker do
  @moduledoc false
  # Collects last-access times in memory and writes them to the registry in
  # batches, so a query never causes a registry write. Times are approximate.
  use GenServer

  alias MarionetteDB.Instance

  def start_link(opts), do: GenServer.start_link(__MODULE__, opts, name: Keyword.fetch!(opts, :name))

  def touch(%Instance{tracker: table}, id) do
    :ets.insert(table, {id, DateTime.utc_now()})
    :ok
  end

  def flush(%Instance{tracker: server}), do: GenServer.call(server, :flush, 30_000)

  @impl true
  def init(opts) do
    Process.flag(:trap_exit, true)
    table = Keyword.fetch!(opts, :name)
    :ets.new(table, [:named_table, :public, :set, write_concurrency: true])

    state = %{
      table: table,
      instance: Keyword.fetch!(opts, :instance),
      interval: Keyword.fetch!(opts, :interval_ms)
    }

    schedule(state)
    {:ok, state}
  end

  @impl true
  def handle_call(:flush, _from, state), do: {:reply, do_flush(state), state}

  @impl true
  def handle_info(:flush, state) do
    do_flush(state)
    schedule(state)
    {:noreply, state}
  end

  def handle_info(_, state), do: {:noreply, state}

  @impl true
  def terminate(_reason, state), do: do_flush(state)

  defp do_flush(state) do
    entries = :ets.tab2list(state.table)

    if entries != [] do
      Enum.each(entries, &:ets.delete_object(state.table, &1))

      try do
        Instance.registry(Instance.fetch!(state.instance), :touch, [entries])
      rescue
        _ -> :ok
      catch
        _, _ -> :ok
      end
    end

    :ok
  end

  defp schedule(%{interval: interval}), do: Process.send_after(self(), :flush, interval)
end
