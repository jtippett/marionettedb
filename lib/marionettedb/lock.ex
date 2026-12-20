defmodule MarionetteDB.Lock do
  @moduledoc false
  # The migration lock of one database: at most one caller, on any gateway node,
  # holds it at a time. `MarionetteDB.with_migration_lock/3` describes it.
  #
  # The lock is a user lock on the storage host, held by a session that a
  # process of its own keeps open. That process watches the caller, so the lock
  # ends when the function returns or raises, when the caller is killed, and
  # when this node or its connection is lost. The caller remembers the session
  # in its process dictionary: that is what lets it migrate under its own lock,
  # and what a migration checks just before its swap.

  alias MarionetteDB.{Error, Instance}
  alias MarionetteDB.Registry.Record

  # How long taking the lock may take. The lock itself is never waited for.
  @take_ms 15_000
  # The session is idle while the caller works. If this node vanishes without
  # closing its sockets, the server ends the session, and the lock, after this long.
  @idle_s 30
  @ping_ms 10_000

  @doc "The connection id of the session that holds the lock for this process, or nil."
  @spec held(String.t()) :: non_neg_integer() | nil
  def held(database_id), do: Process.get({__MODULE__, database_id})

  @doc "Runs `fun` holding the lock. A process that already holds it just runs `fun`."
  @spec run(Instance.t(), Record.t(), (-> result)) :: {:ok, result} | {:error, Error.t()} when result: var
  def run(%Instance{} = instance, %Record{id: id} = record, fun) when is_function(fun, 0) do
    if held(id) do
      {:ok, fun.()}
    else
      with {:ok, holder, connection_id} <- take(instance, record) do
        Process.put({__MODULE__, id}, connection_id)

        try do
          {:ok, fun.()}
        after
          Process.delete({__MODULE__, id})
          release(holder)
        end
      end
    end
  end

  defp take(instance, record) do
    caller = self()

    {holder, ref} =
      spawn_monitor(fn -> hold(instance.adapter, instance.host, record.physical_name, caller) end)

    receive do
      {^holder, {:ok, connection_id}} ->
        Process.demonitor(ref, [:flush])
        {:ok, holder, connection_id}

      {^holder, {:error, :held}} ->
        Process.demonitor(ref, [:flush])

        {:error,
         Error.new(
           :conflict,
           "another caller is migrating this database or holds its migration lock; nothing was changed"
         )}

      {^holder, {:error, _}} ->
        Process.demonitor(ref, [:flush])
        {:error, unreachable()}

      {:DOWN, ^ref, _, _, _} ->
        {:error, unreachable()}
    after
      @take_ms ->
        Process.demonitor(ref, [:flush])
        Process.exit(holder, :kill)
        {:error, unreachable()}
    end
  end

  defp unreachable,
    do:
      Error.new(
        :unavailable,
        "the storage host could not be reached to take the migration lock; nothing was changed"
      )

  # Waits until the lock is released on the server, so the next caller is not refused.
  defp release(holder) do
    ref = Process.monitor(holder)
    send(holder, :release)

    receive do
      {:DOWN, ^ref, _, _, _} -> :ok
    after
      @take_ms -> Process.exit(holder, :kill)
    end
  end

  # ---- the process that owns the session ---------------------------------

  defp hold(adapter, host, name, caller) do
    ref = Process.monitor(caller)

    case adapter.take_lock(host, name, @idle_s) do
      {:ok, conn, connection_id} ->
        send(caller, {self(), {:ok, connection_id}})
        holding(adapter, conn, name, ref)

      {:error, _} = error ->
        send(caller, {self(), error})
    end
  end

  defp holding(adapter, conn, name, ref) do
    receive do
      :release -> adapter.release_lock(conn, name)
      # Closing the socket is enough: the server gives up the locks of a session that ends.
      {:DOWN, ^ref, _, _, _} -> adapter.release_lock(conn, name)
    after
      @ping_ms ->
        # A session that no longer answers has lost the lock. Nothing more to do:
        # a migration under it finds that out before its swap.
        if adapter.keep_lock(conn) == :ok, do: holding(adapter, conn, name, ref)
    end
  end
end
