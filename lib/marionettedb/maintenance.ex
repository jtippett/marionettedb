defmodule MarionetteDB.Maintenance do
  @moduledoc false
  # The background worker: purges databases whose retention has run out (unless
  # the policy's auto_purge is off), measures sizes a batch at a time, and runs
  # the reconciler. Every node may
  # run one; all of the work is idempotent and guarded by compare-and-set.
  use GenServer
  require Logger

  alias MarionetteDB.{Instance, Lifecycle, Reconciler, Stats}

  def start_link(opts), do: GenServer.start_link(__MODULE__, opts, name: Keyword.fetch!(opts, :name))

  @impl true
  def init(opts) do
    state = %{
      instance: Keyword.fetch!(opts, :instance),
      interval: Keyword.get(opts, :interval_ms),
      reconcile_interval: Keyword.get(opts, :reconcile_interval_ms),
      last_reconcile: System.monotonic_time(:millisecond)
    }

    schedule(state)
    {:ok, state}
  end

  @impl true
  def handle_info(:tick, state) do
    instance = Instance.fetch!(state.instance)
    if instance.policy.auto_purge, do: guarded(:purge, fn -> Lifecycle.purge_due(instance) end)
    guarded(:stats, fn -> Stats.collect(instance) end)

    now = System.monotonic_time(:millisecond)

    state =
      if state.reconcile_interval && now - state.last_reconcile >= state.reconcile_interval do
        guarded(:reconcile, fn -> Reconciler.run(instance) end)
        %{state | last_reconcile: now}
      else
        state
      end

    schedule(state)
    {:noreply, state}
  end

  def handle_info(_, state), do: {:noreply, state}

  # A failing registry or host must not take the worker down; the next tick tries again.
  defp guarded(step, fun) do
    fun.()
  rescue
    e -> Logger.warning("MarionetteDB maintenance step #{step} failed: #{Exception.message(e)}")
  catch
    kind, _reason -> Logger.warning("MarionetteDB maintenance step #{step} failed: #{kind}")
  end

  defp schedule(%{interval: interval}) when is_integer(interval) and interval > 0 do
    # Jitter keeps several nodes from working in step.
    Process.send_after(self(), :tick, interval + :rand.uniform(div(interval, 10) + 1))
  end

  defp schedule(_), do: :ok
end
