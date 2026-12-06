defmodule MarionetteDB.Admission do
  @moduledoc false
  # Bounds concurrent executions on this node. A slot is tied to the process that
  # took it and is freed when that process releases it or dies, so a killed
  # worker cannot leak a slot.
  use GenServer

  def start_link(opts),
    do: GenServer.start_link(__MODULE__, Keyword.fetch!(opts, :max), name: Keyword.fetch!(opts, :name))

  @spec acquire(GenServer.server()) :: :ok | :full
  def acquire(server), do: GenServer.call(server, :acquire)

  @spec release(GenServer.server()) :: :ok
  def release(server), do: GenServer.call(server, :release)

  @impl true
  def init(max), do: {:ok, %{max: max, holders: %{}}}

  @impl true
  def handle_call(:acquire, {pid, _}, state) do
    cond do
      Map.has_key?(state.holders, pid) -> {:reply, :ok, state}
      map_size(state.holders) >= state.max -> {:reply, :full, state}
      true -> {:reply, :ok, put_in(state.holders[pid], Process.monitor(pid))}
    end
  end

  def handle_call(:release, {pid, _}, state) do
    case Map.pop(state.holders, pid) do
      {nil, _} ->
        {:reply, :ok, state}

      {ref, holders} ->
        Process.demonitor(ref, [:flush])
        {:reply, :ok, %{state | holders: holders}}
    end
  end

  @impl true
  def handle_info({:DOWN, _ref, :process, pid, _}, state),
    do: {:noreply, %{state | holders: Map.delete(state.holders, pid)}}
end
